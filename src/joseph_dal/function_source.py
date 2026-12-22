"""Batch a trusted local daily function into verified, replayable DAL revisions."""

from __future__ import annotations

import json
import re
from collections import defaultdict
from collections.abc import Callable, Iterable, Iterator, Mapping
from contextlib import closing
from dataclasses import dataclass, field, replace
from datetime import UTC, date, datetime, time, timedelta
from hashlib import sha256
from inspect import signature
from pathlib import Path
from tempfile import TemporaryDirectory
from types import ModuleType
from typing import Any, ClassVar, get_args, is_typeddict
from uuid import uuid4

from joseph_api import RevisionRecord

from joseph_dal.batch import (
    BatchProviderRegistration,
    _BatchSource,
    _check_cache_namespace,
    discover_batch_providers,
    resolve_cache_root,
    select_preflight,
)
from joseph_dal.coverage import Coverage, CoverageCell
from joseph_dal.legacy_adapter import LegacyAdapter, register_legacy_adapter
from joseph_dal.preflight import PreflightResult, SourceSpec, _preflight, preflight
from joseph_dal.protocols import CapabilityDeclaration
from joseph_dal.row_provider import RowProviderSpec
from joseph_dal.row_registration import register_row_provider
from joseph_dal.schemas import LOCAL_DAILY, default_registry
from joseph_dal.streaming import Stream, open_stream
from joseph_dal.verify import AdmittedRevision

Key = tuple[str, date]
Row = dict[str, Any]
DailyFunction = Callable[..., Iterable[Mapping[str, Any]]]
_CAP = "customized-data"
_V1_SCHEMA = "local-daily-v1"
_V1_DATA = "rows.json"
_V1_BOUNDARY = "closed-week-before.txt"


@dataclass(frozen=True)
class LocalResult:
    rows: tuple[Row, ...]
    gaps: frozenset[Key]
    manifest: dict[str, Any]
    _declared: tuple[str, ...] = ()

    @property
    def fields(self) -> tuple[str, ...]:
        return tuple(sorted({key for row in self.rows for key in row})) or self._declared

    @property
    def unverified(self) -> frozenset[Key]:
        return frozenset(_key(row) for row in self.rows if row.get("known_at") is None)


def _json(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, allow_nan=False, separators=(",", ":")).encode()


def _cell(symbol: str, day: date) -> CoverageCell:
    if not isinstance(symbol, str) or not symbol.strip() or type(day) is not date:
        raise ValueError("expected a nonempty symbol and a date")
    return CoverageCell(_CAP, day, symbol)


def _key(row: Mapping[str, Any]) -> Key:
    day = row["day"]
    if isinstance(day, str):
        day = date.fromisoformat(day)
    _cell(row["symbol"], day)
    return row["symbol"], day


def _cell_key(cell: CoverageCell) -> Key:
    if cell.symbol is None or cell.day is None or cell.capability_id != _CAP:
        raise ValueError("invalid local daily coordinate")
    return cell.symbol, cell.day


class DuplicateLocalRow(ValueError):
    """A function returned the same symbol and day twice."""


class UnexpectedLocalRow(ValueError):
    """A function returned a coordinate outside the requested rectangle."""


class InvalidLocalRow(ValueError):
    """A local row must have a symbol, date and value and use aware known_at clocks."""


class LocalFunctionError(ValueError):
    """Failure inside researcher code, without any provider error details."""


def _fetch(fn: DailyFunction, params: str, gaps: frozenset[CoverageCell]) -> list[Row]:
    # Group only identical day sets, never fetch the full sparse cross product.
    dates: dict[str, set[date]] = defaultdict(set)
    for cell in gaps:
        symbol, day = _cell_key(cell)
        dates[symbol].add(day)
    batches: dict[tuple[date, ...], list[str]] = defaultdict(list)
    for symbol in sorted(dates):
        batches[tuple(sorted(dates[symbol]))].append(symbol)
    rows: dict[Key, Row] = {}
    for days, symbols in batches.items():
        expected = {(s, d) for s in symbols for d in days}
        try:
            batch = list(fn(symbols, list(days), **json.loads(params)))
        except Exception:  # noqa: BLE001
            raise LocalFunctionError from None
        for raw in batch:
            row = dict(raw)
            key = _key(row)
            if key not in expected:
                raise UnexpectedLocalRow
            if key in rows:
                raise DuplicateLocalRow
            row["day"] = key[1].isoformat()
            if not all(isinstance(name, str) and name.strip() for name in row):
                raise InvalidLocalRow
            if not row.keys() - {"symbol", "day", "known_at"}:
                raise InvalidLocalRow
            clock = row.get("known_at")
            if clock is not None:
                if isinstance(clock, str):
                    clock = datetime.fromisoformat(clock)
                if not isinstance(clock, datetime) or clock.utcoffset() is None:
                    raise InvalidLocalRow
                row["known_at"] = clock.astimezone(UTC).isoformat()
            rows[key] = row
    return [rows[key] for key in sorted(rows, key=lambda pair: (pair[1], pair[0]))]


def _week() -> date:
    today = datetime.now(UTC).date()
    return today - timedelta(days=today.weekday())


def _row_spec(
    identity: str, fetch: Callable[[frozenset[CoverageCell]], list[Row]]
) -> RowProviderSpec:
    def rows(gaps: frozenset[CoverageCell]) -> list[Row]:
        return [
            {
                "day": row["day"],
                "symbol": row["symbol"],
                "payload": _json(
                    {k: v for k, v in row.items() if k not in ("day", "symbol")}
                ).decode(),
            }
            for row in fetch(gaps)
        ]

    return RowProviderSpec(
        provider_id=identity,
        capability_id=_CAP,
        fields=("payload",),
        pit_fields=(),
        cell_key=lambda row: _cell(row["symbol"], date.fromisoformat(row["day"])),
        fetch=rows,
    )


def _registration(
    identity: str, fetch: Callable[[frozenset[CoverageCell]], list[Row]] | None = None
) -> BatchProviderRegistration:
    def refuse(gaps: frozenset[CoverageCell]) -> list[Row]:
        raise PermissionError("local replay cannot acquire")

    return register_row_provider(
        _row_spec(identity, refuse if fetch is None else fetch),
        registry=default_registry(),
        transports=("file",) if fetch is None else ("live",),
        published_only=fetch is None,
        week=lambda: _week(),
    )


def _legacy_registration(identity: str) -> BatchProviderRegistration:
    """Read-only reader for pinned local-daily-v1 revisions (whole-file JSON); v2 is written only."""
    default_registry().admit_version(_CAP, _V1_SCHEMA)

    class Provider:
        provider_id = identity
        transports = ("file",)
        published_only = True
        capabilities = (
            CapabilityDeclaration(
                capability_id=_CAP,
                schema_version=_V1_SCHEMA,
                source=identity,
                history_mode="by_date",
            ),
        )

        @staticmethod
        def compatible(revision: AdmittedRevision) -> bool:
            return revision.record.source == identity

        @staticmethod
        def closed_week_before() -> date:
            return _week()

        @staticmethod
        def closed_week_before_for_revision(revision: AdmittedRevision) -> date:
            if not any(f.path == _V1_BOUNDARY for f in revision.record.files):
                return date.min
            raw = revision.read_bytes(_V1_BOUNDARY)
            return min(_week(), date.fromisoformat(raw.decode()))

        @staticmethod
        def coverage(revision: AdmittedRevision) -> Coverage:
            rows = json.loads(revision.read_bytes(_V1_DATA))
            cells = frozenset(_cell(*_key(row)) for row in rows)
            if len(cells) != len(rows):
                raise DuplicateLocalRow
            return Coverage(identity, _V1_SCHEMA, cells, True)

        @staticmethod
        def iter_events(
            revision: AdmittedRevision, capability: str
        ) -> Iterator[tuple[CoverageCell, datetime, Row]]:
            for raw in json.loads(revision.read_bytes(_V1_DATA)):
                symbol, day = _key(raw)
                payload = {k: v for k, v in raw.items() if k not in ("day", "symbol")}
                row = {"day": day, "symbol": symbol, "payload": _json(payload).decode()}
                yield _cell(symbol, day), datetime.combine(day, time.min, UTC), row

    module = ModuleType("local_daily_v1")
    vars(module)["DAL_PROVIDERS"] = {identity: Provider}
    return discover_batch_providers([module], controlled=True)[identity]


def _has_v1(cache: Path) -> bool:
    return cache.is_dir() and any(
        _V1_SCHEMA.encode() in receipt.read_bytes()
        for receipt in cache.glob("*/receipt.json")
        if not receipt.parent.name.startswith(".")
        and not receipt.parent.is_symlink()
        and not receipt.is_symlink()
        and receipt.is_file()
    )


@dataclass(kw_only=True)
class _PreparingSource(_BatchSource):
    """Select via the published reader's per-revision boundary, dispatch gaps via live DAL."""

    fetch: Callable[[frozenset[CoverageCell]], list[Row]] | None = field(repr=False)

    def acquire(self, demand: frozenset[CoverageCell]) -> Iterator[Path]:
        if self.fetch is None:
            raise PermissionError("local acquisition not authorized")
        live = _registration(self.source, self.fetch)
        return _BatchSource(
            live, live.capabilities[_CAP], self.read_policy, self.work_dir, self.target_dir
        ).acquire(demand)


def _result(selection: PreflightResult, declared: tuple[str, ...] = ()) -> LocalResult:
    rows: list[Row] = []
    for scoped in selection.revisions:
        stream: Stream[Any, Row] = open_stream([scoped], _CAP)
        with closing(stream):
            while stream.peek() is not None:
                rows.append(stream.next())
    rows = [
        {"symbol": row["symbol"], "day": row["day"].isoformat(), **json.loads(row["payload"])}
        for row in rows
    ]
    rows.sort(key=lambda row: (row["day"], row["symbol"]))
    return LocalResult(
        tuple(rows), frozenset(map(_cell_key, selection.gaps)), selection.manifest, declared
    )


@dataclass(frozen=True)
class LocalSource:
    """Function-backed inputs. Only prepare(..., allow_acquire=True) may call the function."""

    capability: ClassVar[str] = _CAP
    source: str
    version: str
    fields: tuple[str, ...]
    registration: BatchProviderRegistration = field(repr=False)
    _fetch: Callable[[frozenset[CoverageCell]], list[Row]] = field(repr=False)

    def preflight(self, keys: Iterable[Key], *, cache_dir: Path | None = None) -> LocalResult:
        return self.prepare(keys, cache_dir=cache_dir)

    def prepare(
        self, keys: Iterable[Key], *, cache_dir: Path | None = None, allow_acquire: bool = False
    ) -> LocalResult:
        if type(allow_acquire) is not bool:
            raise TypeError("allow_acquire must be bool")
        demand = frozenset(_cell(*key) for key in keys)
        if not demand:
            raise ValueError("supply at least one daily coordinate")
        identity = self.registration.provider_id
        reg = self.registration
        cache = resolve_cache_root(cache_dir) / (
            "provider-" + sha256(identity.encode()).hexdigest()
        )
        _check_cache_namespace(cache)
        with TemporaryDirectory() as work:
            source = _PreparingSource(
                reg,
                reg.capabilities[_CAP],
                "local_first",
                Path(work),
                cache,
                on_gap="dispatch" if allow_acquire else "reject",
                fetch=self._fetch if allow_acquire else None,
            )
            source._check_offline_methods(cached=True)
            selection = _preflight(
                demand,
                source,
                cache_dir=cache,
                allow_partial=True,
                dispatch_partial=allow_acquire,
                persist_manifest=False,
            )
            return _result(selection, self.fields)


def local(
    fn: DailyFunction,
    *,
    source: str | None = None,
    version: str | None = None,
    params: Mapping[str, Any] | None = None,
) -> LocalSource:
    """Adapt fn(symbols, days, **params). Supply a stable source and version for shared use."""
    for name, value in (("version", version), ("source", source)):
        if value is not None and (type(value) is not str or not value.strip()):
            raise ValueError(f"{name} requires a nonempty string")
    try:
        if params is not None and not isinstance(params, Mapping):
            raise TypeError
        supplied = dict(params) if params is not None else {}
        values = _json(supplied).decode()
        if json.loads(values) != supplied:
            raise ValueError
        sig = signature(fn)
        sig.bind([], [], **supplied)
    except Exception:  # noqa: BLE001
        raise ValueError("expected fn(symbols, days, **params) with JSON parameters") from None
    annotation = get_args(sig.return_annotation)
    fields = ()
    if annotation and is_typeddict(annotation[0]):
        fields = tuple(sorted(annotation[0].__annotations__))
    label = source or getattr(fn, "__name__", "local")
    if not isinstance(label, str) or not label.strip():
        raise ValueError("supply a local source name")
    revision = version if source and version else uuid4().hex
    identity = "local-" + sha256(_json([label, revision, values])).hexdigest()
    return LocalSource(
        label, revision, fields, _registration(identity), lambda gaps: _fetch(fn, values, gaps)
    )


def _replay_historical_local(manifest: Mapping[str, Any], identity: str) -> LocalResult:
    """Replay only explicitly recorded old receipts; never discover them as cache hits."""
    from joseph_dal.partitioned import read_partition_manifest
    from joseph_dal.row_store import iter_rows

    if manifest.get("status") != "success" or manifest.get("capability_id") != "local-daily":
        raise ValueError("invalid historical local manifest")
    version = manifest.get("schema_version")
    if version not in (_V1_SCHEMA, LOCAL_DAILY.schema_version):
        raise ValueError("unsupported historical local schema")
    if any(row.get("capability_id") != "local-daily" for row in manifest["demand"]):
        raise ValueError("invalid historical demand capability")
    requested = frozenset(_cell(*_key(row)) for row in manifest["demand"])
    if not requested:
        raise ValueError("empty historical local demand")

    def old_cell(row: Mapping[str, Any]) -> CoverageCell:
        symbol, day = _key(row)
        return CoverageCell("local-daily", day, symbol)

    def coverage(revision: AdmittedRevision) -> Coverage:
        if version == _V1_SCHEMA:
            rows = json.loads(revision.read_bytes(_V1_DATA))
            cells = frozenset(old_cell(row) for row in rows)
            if len(cells) != len(rows):
                raise DuplicateLocalRow
            return Coverage(identity, version, cells, True)
        return read_partition_manifest(revision).coverage

    def decode(
        revision: AdmittedRevision, cells: frozenset[CoverageCell]
    ) -> Iterator[tuple[CoverageCell, datetime, Row]]:
        if version == _V1_SCHEMA:
            for raw in json.loads(revision.read_bytes(_V1_DATA)):
                cell = old_cell(raw)
                if cell in cells:
                    payload = {k: v for k, v in raw.items() if k not in ("day", "symbol")}
                    assert cell.day is not None
                    yield (
                        cell,
                        datetime.combine(cell.day, time.min, UTC),
                        {
                            "day": cell.day,
                            "symbol": cell.symbol,
                            "payload": _json(payload).decode(),
                        },
                    )
        else:
            yield from iter_rows(
                revision, spec=replace(LOCAL_DAILY, capability_id="local-daily"), cells=cells
            )

    reg = register_legacy_adapter(
        LegacyAdapter("local-daily", identity, identity, version, "local-daily", coverage, decode)
    )
    revisions: list[Any] = []
    seen: set[CoverageCell] = set()
    rows = manifest.get("revisions")
    if not isinstance(rows, list):
        raise TypeError("invalid historical revisions")
    with TemporaryDirectory() as work:
        source = _BatchSource(reg, reg.capabilities[_CAP], "strict_local", Path(work), Path(work))
        for item in rows:
            record = RevisionRecord.model_validate(item["record"])
            if (record.source, record.capability_id, record.schema_version) != (
                identity,
                "local-daily",
                version,
            ):
                raise ValueError("historical revision identity mismatch")
            if any(cell.get("capability_id") != "local-daily" for cell in item["scope"]):
                raise ValueError("invalid historical scope capability")
            scope = frozenset(_cell(*_key(cell)) for cell in item["scope"])
            if not scope or not scope <= requested or seen & scope:
                raise ValueError("invalid historical revision scope")
            selected = preflight(
                scope,
                SourceSpec(source, revisions=(Path(item["root"]),)),
                expected_record=record,
                persist_manifest=False,
            )
            revisions.extend(selected.revisions)
            seen.update(scope)
    if seen != requested:
        raise ValueError("historical manifest has uncovered demand")
    return _result(PreflightResult(tuple(revisions), [], dict(manifest)))


def replay_local(manifest: Mapping[str, Any]) -> LocalResult:
    """Replay a successful local daily selection from its original verified files."""
    identity = manifest["source"]
    if not isinstance(identity, str) or not re.fullmatch(r"local-[0-9a-f]{64}", identity):
        raise ValueError("expected a local daily manifest")
    if manifest.get("capability_id") == "local-daily":
        return _replay_historical_local(manifest, identity)
    reg = (
        _legacy_registration(identity)
        if manifest.get("schema_version") == _V1_SCHEMA
        else _registration(identity)
    )
    demand = {_cell(*_key(row)) for row in manifest["demand"]}
    with TemporaryDirectory() as work:
        _, selection = select_preflight(
            demand,
            [identity],
            {identity: reg},
            work_dir=Path(work),
            manifest=manifest,
            persist_manifest=False,
        )
        return _result(selection)

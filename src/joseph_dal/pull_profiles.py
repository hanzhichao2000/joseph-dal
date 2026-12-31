"""Read-only resolver for explicitly composed pull profiles."""

from __future__ import annotations

import hashlib
import json
import re
import tomllib
from datetime import date
from pathlib import Path
from typing import Any

_ID = re.compile(r"[a-z][a-z0-9-]*\Z")
_OUTPUTS = frozenset({"daily", "minute", "terms"})
_DATASET_KEYS = frozenset(
    {
        "version",
        "id",
        "asset",
        "market",
        "timezone",
        "products",
        "exchanges",
        "frequency",
        "universe",
        "purpose",
        "start",
        "sources",
    }
)


def _mapping(value: Any, name: str) -> dict[str, Any]:
    if not isinstance(value, dict) or not all(isinstance(k, str) for k in value):
        raise ValueError(f"invalid {name}")
    return value


def _keys(value: dict[str, Any], allowed: frozenset[str], name: str) -> None:
    if set(value) - allowed:
        raise ValueError(f"unknown fields in {name}")


def _id(value: Any, name: str) -> str:
    if not isinstance(value, str) or not _ID.fullmatch(value):
        raise ValueError(f"invalid {name}")
    return value


def _string(value: Any, name: str) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError(f"invalid {name}")
    return value


def _strings(value: Any, name: str, *, empty: bool = False) -> list[str]:
    if not isinstance(value, list) or (not value and not empty):
        raise ValueError(f"invalid {name}")
    result = [_string(item, name) for item in value]
    if len(set(result)) != len(result):
        raise ValueError(f"duplicate {name}")
    return result


def _date(value: Any, name: str) -> str:
    if isinstance(value, date):
        return value.isoformat()
    text = _string(value, name)
    try:
        if date.fromisoformat(text).isoformat() != text:
            raise ValueError
    except ValueError:
        raise ValueError(f"invalid {name}") from None
    return text


def _read(path: Path, name: str) -> dict[str, Any]:
    try:
        with path.open("rb") as stream:
            return tomllib.load(stream)
    except (OSError, tomllib.TOMLDecodeError) as exc:
        raise ValueError(f"cannot read {name}") from exc


def _reference(root: Path, directory: str, ident: str) -> dict[str, Any]:
    candidate = root / directory / f"{ident}.toml"
    try:
        resolved = candidate.resolve(strict=True)
        resolved.relative_to(root)
        resolved.relative_to((root / directory).resolve(strict=True))
        if not (root / directory).resolve().is_relative_to(root):
            raise ValueError
    except (OSError, ValueError, RuntimeError):
        raise ValueError(f"invalid {directory} reference {ident}") from None
    return _read(resolved, f"{directory} reference {ident}")


def _closure(graph: dict[str, list[str]], roots: set[str]) -> set[str]:
    visited: set[str] = set()
    active: set[str] = set()

    def visit(role: str) -> None:
        if role in active:
            raise ValueError("dependency cycle")
        if role in visited:
            return
        if role not in graph:
            raise ValueError(f"missing dependency {role}")
        active.add(role)
        for dependency in graph[role]:
            visit(dependency)
        active.remove(role)
        visited.add(role)

    for role in roots:
        visit(role)
    return visited


def resolve(
    path: Path, policy: dict[str, Any], selector: str = "all", source: str = "all"
) -> dict[str, Any]:
    """Resolve and validate a v2 profile without loading plugins or writing state."""
    try:
        root = path.resolve(strict=True).parent
    except (OSError, RuntimeError):
        raise ValueError("invalid config") from None
    main = _read(path, "config")
    _keys(main, frozenset({"version", "pull", "lake"}), "config")
    if type(main.get("version")) is not int or main["version"] != 2:
        raise ValueError("config must be version 2")
    pull = _mapping(main.get("pull"), "pull")
    _keys(pull, frozenset({"datasets", "end", "progress"}), "pull")
    ids = [_id(item, "dataset id") for item in _strings(pull.get("datasets"), "datasets")]
    end_value = pull.get("end", "latest")
    end = "latest" if end_value == "latest" else _date(end_value, "end")
    progress = pull.get("progress", True)
    if not isinstance(progress, bool):
        raise ValueError("invalid progress")  # noqa: TRY004
    lake = _mapping(main.get("lake", {}), "lake")
    _keys(lake, frozenset({"root"}), "lake")
    override = lake.get("root")
    if override is not None:
        _string(override, "lake root")
        if override not in _strings(policy.get("allowed_targets"), "allowed targets"):
            raise ValueError("unauthorized target")
    bindings = _mapping(policy.get("bindings"), "bindings")
    datasets: list[dict[str, Any]] = []
    digest_bindings: list[dict[str, Any]] = []
    references: dict[str, Any] = {}
    for ident in ids:
        if ident in ("all", "update"):
            raise ValueError("reserved selector")
        raw = _reference(root, "datasets.d", ident)
        _keys(raw, _DATASET_KEYS, "dataset")
        if type(raw.get("version")) is not int or raw["version"] != 2 or raw.get("id") != ident:
            raise ValueError(f"invalid dataset {ident}")
        asset = _id(raw.get("asset"), "asset")
        item: dict[str, Any] = {"id": ident, "asset": asset}
        for key in ("market", "timezone", "universe", "purpose"):
            item[key] = _string(raw.get(key), key)
        for key in ("frequency", "exchanges"):
            item[key] = _strings(raw.get(key), key)
        item["products"] = _strings(raw.get("products", []), "products", empty=True)
        item["start"] = _date(raw["start"], "start") if "start" in raw else None
        roles = _mapping(raw.get("sources"), "sources")
        if not roles:
            raise ValueError("missing roles")
        required = {"calendar", "catalog", "daily"}
        if asset == "futures":
            required |= {"membership", "terms"}
            if any(freq in {"1m", "5m"} for freq in item["frequency"]):
                required.add("minute")
        if not required.issubset(roles):
            raise ValueError(f"missing roles for {ident}")
        graph: dict[str, list[str]] = {}
        sources: dict[str, str] = {}
        selected_bindings: dict[str, Any] = {}
        for role, source_id in roles.items():
            _id(role, "role")
            source_id = _id(source_id, "source id")
            if source_id == "all":
                raise ValueError("reserved source")
            if source_id not in references:
                references[source_id] = _reference(root, "sources.d", source_id)
            src = references[source_id]
            _keys(src, frozenset({"version", "id", "provider"}), "source")
            if (
                type(src.get("version")) is not int
                or src["version"] != 2
                or src.get("id") != source_id
            ):
                raise ValueError(f"invalid source {source_id}")
            provider = _id(src.get("provider"), "provider")
            try:
                binding = _mapping(bindings[provider][asset][role], "binding")
            except (KeyError, TypeError):
                raise ValueError(f"missing binding for {ident}/{role}") from None
            for key in ("plugin", "version", "account", "target"):
                _string(binding.get(key), f"binding {key}")
            _strings(binding.get("fields"), "binding fields")
            graph[role] = [
                _id(dep, "dependency")
                for dep in _strings(binding.get("depends"), "dependencies", empty=True)
            ]
            if override is not None and binding["target"] != override:
                raise ValueError("unauthorized target override")
            sources[role] = source_id
            selected_bindings[role] = {"provider": provider, "binding": binding}
        required_dependencies = {"daily": {"calendar", "catalog"}}
        if asset == "futures":
            required_dependencies["daily"].add("membership")
            if "minute" in graph:
                required_dependencies["minute"] = {"calendar", "membership"}
        for role, required_deps in required_dependencies.items():
            if not required_deps.issubset(_closure(graph, {role})):
                raise ValueError(f"missing required dependencies for {role}")
        _closure(graph, set(graph))
        if selector in ("all", "update"):
            matched = True
        elif selector in ("etf", "futures", "index"):
            matched = asset == selector
        else:
            matched = ident == selector
        if not matched:
            continue
        outputs = {
            role
            for role in graph
            if role in _OUTPUTS and (source == "all" or sources[role] == source)
        }
        if not outputs:
            raise ValueError(f"no matching output source for {ident}")
        visited = _closure(graph, outputs)
        if visited & _OUTPUTS != outputs:
            raise ValueError("incompatible output dependency")
        item["sources"] = {role: value for role, value in sources.items() if role in visited}
        item["providers"] = {
            role: binding["provider"]
            for role, binding in selected_bindings.items()
            if role in visited
        }
        datasets.append(item)
        digest_bindings.append(
            {role: binding for role, binding in selected_bindings.items() if role in visited}
        )
    if not datasets:
        raise ValueError("no matching datasets")
    try:
        canonical = json.dumps(
            {
                "datasets": datasets,
                "bindings": digest_bindings,
                "end": end,
                "progress": progress,
            },
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        )
    except (TypeError, ValueError):
        raise ValueError("invalid binding values") from None
    return {
        "datasets": datasets,
        "digest": hashlib.sha256(canonical.encode()).hexdigest(),
        "end": end,
        "progress": progress,
    }

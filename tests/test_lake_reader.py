import subprocess
import sys
from pathlib import Path


def test_offline_batch_reader(tmp_path):
    from test_lake_snapshot import D, E, batch, publish

    root = tmp_path / "lake"
    pin = publish(root, [batch(root / "early", "early", D, D), batch(root / "late", "late", D, E)])
    publish(
        root, [batch(root / "early", "early", D, D), batch(root / "fix", "late", E, E, 30)], pin
    )

    def state():
        return {p: p.stat().st_mtime_ns for p in root.rglob("*")}

    before = state()
    repo = Path(__file__).resolve().parents[1]

    subprocess.run(
        [sys.executable, "-I", str(Path(__file__).resolve()), str(repo), str(root), pin],
        cwd=tmp_path,
        check=True,
    )
    assert before == state()


def _offline(repo, root, pin):

    import socket
    import tomllib
    from datetime import date

    sys.path[:0] = [str(repo / "src"), str(repo / "providers/lake/src")]

    def refuse(*args):
        raise AssertionError("offline reader attempted network access")

    socket.socket.connect = socket.create_connection = socket.getaddrinfo = refuse
    from importlib import import_module
    from importlib.metadata import EntryPoint

    from joseph_dal.batch import discover_batch_providers, select_preflight
    from joseph_dal.coverage import CoverageCell
    from joseph_dal.schemas import default_registry
    from joseph_dal.streaming import open_stream

    group = "joseph_dal.providers"
    entries = tomllib.loads((repo / "providers/lake/pyproject.toml").read_text())["project"][
        "entry-points"
    ][group]
    name = "lake_spot_bar"
    ep = EntryPoint(name=name, value=entries[name], group=group)
    module = import_module(ep.module)
    for key, value in entries.items():
        assert EntryPoint(name=key, value=value, group=group).load() is module.DAL_PROVIDERS[key]
    settings = {name: {"root": str(root), "pin": pin}}
    providers = discover_batch_providers(
        [module], provider_ids={name}, schemas=default_registry(), provider_settings=settings
    )
    registration = providers[name]
    assert registration.transports == ("file",)
    assert registration.capabilities["spot-bar"].source.endswith(pin)
    demand = [
        CoverageCell("spot-bar", date.fromisoformat(day), "AAA")
        for day in ("2024-01-31", "2024-02-01")
    ]
    _, first = select_preflight(
        demand, [name], providers, cache_dir=Path.cwd() / "cache", work_dir=Path.cwd() / "work"
    )
    _, replay = select_preflight(
        demand,
        [name],
        providers,
        work_dir=Path.cwd() / "replay",
        manifest=first.manifest,
        read_policy="strict_local",
    )
    stream = open_stream(replay.revisions, "spot-bar")
    rows = []
    while stream.peek() is not None:
        rows.append(stream.next())
    stream.close()
    assert [r["close"] for r in rows] == [41, 11]
    assert [r["data_provider"] for r in rows] == ["early", "late"]
    assert all(
        r["source_revision"] and r["fetched_at"].year == 2025 and r["known_at"] for r in rows
    )
    assert not any(m.startswith(("joseph_dal_cnequity", "joseph_dal_tiingo")) for m in sys.modules)

    try:
        registration.provider.row_spec.fetch(
            frozenset([CoverageCell("spot-bar", date(2024, 1, 31), "BBB")])
        )
    except ValueError as exc:
        assert "scope" in str(exc)
    else:
        raise AssertionError("accepted out-of-scope request")


def test_versioned_factories(tmp_path, monkeypatch):
    import pytest
    from test_v2_export import snapshot

    from joseph_dal.batch import discover_batch_providers, select_preflight
    from joseph_dal.exceptions import ProviderDiscoveryError
    from joseph_dal.schemas import default_registry
    from joseph_dal.streaming import open_stream

    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "providers/lake/src"))
    import joseph_dal_lake

    for cap in ("future-bar", "future-contract-catalog", "execution-terms"):
        root = tmp_path / cap
        pin, cell = snapshot(root, cap)
        name = "lake_" + cap.replace("-", "_")
        with pytest.raises(ProviderDiscoveryError):
            discover_batch_providers(
                [joseph_dal_lake],
                provider_ids={name},
                schemas=default_registry(),
                provider_settings={name: {"root": str(root), "pin": pin}},
            )
        settings = {name: {"root": str(root), "pin": pin, "futures_v2": True}}
        providers = discover_batch_providers(
            [joseph_dal_lake],
            provider_ids={name},
            schemas=default_registry(futures_v2=True),
            provider_settings=settings,
        )
        _, first = select_preflight(
            [cell], [name], providers, work_dir=tmp_path / "work", cache_dir=tmp_path / "cache"
        )
        stream = open_stream(first.revisions, cap)
        assert stream.peek() is not None
        row = stream.next()
        assert row["source_revision"] and row["symbol"] == "CFFEX.IF2401"
        stream.close()


if __name__ == "__main__":
    _offline(Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3])

import subprocess
import sys
from contextlib import contextmanager
from datetime import UTC, date, datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from joseph_dal.coverage import Coverage, CoverageCell


class LocalRevision:
    def __init__(self, path):
        self.path = path

    @contextmanager
    def open_verified(self, path):
        assert path == FixtureProvider.path
        with self.path.open("rb") as data:
            yield data


def test_fixture_provider_preserves_parquet_order(tmp_path):
    path = tmp_path / "data.parquet"
    dates = [date(2023, 11, 2), date(2023, 11, 1), date(2023, 11, 3)]
    pq.write_table(pa.table({"trade_date": dates, "symbol": ["X", "X", "X"]}), path)

    events = list(FixtureProvider().iter_events(LocalRevision(path), "option_bars"))

    assert [event[2]["trade_date"] for event in events] == dates


def test_fixture_provider_reads_batches_on_demand(tmp_path, monkeypatch):
    path = tmp_path / "data.parquet"
    pq.write_table(
        pa.table({"trade_date": [date(2023, 11, 1), date(2023, 11, 2)], "symbol": ["X", "X"]}),
        path,
    )
    parquet_file = pq.ParquetFile
    batches_read = []

    class BatchedParquetFile:
        def __init__(self, data):
            self.file = parquet_file(data)

        def iter_batches(self):
            for batch in self.file.iter_batches(batch_size=1):
                batches_read.append(batch)
                yield batch

    monkeypatch.setattr(pq, "ParquetFile", BatchedParquetFile)
    events = FixtureProvider().iter_events(LocalRevision(path), "option_bars")
    assert next(events)[2]["trade_date"] == date(2023, 11, 1)
    assert len(batches_read) == 1
    assert next(events)[2]["trade_date"] == date(2023, 11, 2)
    assert len(batches_read) == 2
    with pytest.raises(StopIteration):
        next(events)


class FixtureProvider:
    source = "cnequity@0.25.0"
    schema_version = "cne-contract-0.25.0"
    receipt_name = "option_bars.revision.json"
    read_policy = "strict_local"
    transports = ("file",)
    path = "option_bars/year=2023/month=11/data_0.parquet"

    def rows(self, revision):
        with revision.open_verified(self.path) as data:
            for batch in pq.ParquetFile(data).iter_batches():
                yield from batch.to_pylist()

    def coverage(self, revision):
        cells = frozenset(
            CoverageCell("option_bars", row["trade_date"], row["symbol"])
            for row in self.rows(revision)
        )
        return Coverage(self.source, self.schema_version, cells, True)

    def iter_events(self, revision, capability):
        for row in self.rows(revision):
            cell = CoverageCell(capability, row["trade_date"], row["symbol"])
            yield cell, datetime.combine(row["trade_date"], datetime.min.time(), tzinfo=UTC), row


def test_readme_streams_fixture_and_prints_revision_hash():
    readme = Path("README.md").read_text()
    snippet = readme.split("<!-- fixture-stream-start -->\n```python\n", 1)[1].split(
        "\n```\n<!-- fixture-stream-end -->", 1
    )[0]
    assert len(snippet.splitlines()) <= 6
    check = '\nassert events == [{"trade_date": date(2023, 11, 1), "symbol": "X"}]\n'
    result = subprocess.run(
        [sys.executable, "-c", snippet + check], capture_output=True, text=True, check=True
    )
    assert result.stdout.strip() == (
        "f86a363ba02e89ae93f4602d1343a20ab48f1d5ee8d9c66cee666bf2b840f220"
    )

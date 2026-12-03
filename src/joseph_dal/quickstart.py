"""Read the bundled, synthetic quickstart sample through DAL verification.

After installing a wheel with pip, run ``python -m joseph_dal.quickstart`` or use
``from joseph_dal.quickstart import load_sample`` and call ``load_sample()`` in
Python. The result contains synthetic date, symbol, and close values. If the
sample is missing or damaged, reinstall the same version of the package.

Only pip installation of the wheel has been verified; direct ZIP import has not.
"""

from __future__ import annotations

import csv
import io
import sys
from importlib.resources import as_file, files
from pathlib import Path

from joseph_api import RevisionFile, RevisionRecord

from joseph_dal.exceptions import RevisionVerificationError
from joseph_dal.verify import admit_receipt_file

_RECOVERY = "Cannot read the quickstart sample; reinstall the same version of joseph-dal."
_COLUMNS = ["date", "symbol", "close"]
_SAMPLE_PIN = RevisionRecord(
    capability_id="quickstart",
    schema_version="1",
    source="synthetic-original",
    revision_id="1",
    content_digest="4cb2e963e0eae2fc614696728ff3e5977dbd358487c4c7cd7c51e4c8a71f4edb",
    files=(
        RevisionFile(
            path="closes.csv",
            size=106,
            digest="191de83886cfcb6638a6577695810532a7352ffa4be32d09f21f92a419db1318",
        ),
    ),
)


def _read_sample(root: Path) -> list[dict[str, str]]:
    try:
        data = admit_receipt_file(root, "quickstart.revision.json", pin=_SAMPLE_PIN).read_bytes(
            "closes.csv"
        )
        reader = csv.reader(io.StringIO(data.decode("utf-8"), newline=""), strict=True)
        if next(reader, None) != _COLUMNS:
            raise ValueError("invalid header")
        rows = []
        for row in reader:
            if len(row) != len(_COLUMNS):
                raise ValueError("invalid row")
            rows.append(dict(zip(_COLUMNS, row, strict=True)))
        return rows
    except (RevisionVerificationError, UnicodeError, csv.Error, ValueError) as exc:
        raise ValueError(_RECOVERY) from exc


def load_sample() -> list[dict[str, str]]:
    with as_file(files("joseph_dal").joinpath("__init__.py")) as package_file:
        return _read_sample(package_file.parent / "data" / "quickstart")


def main() -> int:
    try:
        rows = load_sample()
    except ValueError as exc:
        print(exc, file=sys.stderr)
        return 1
    writer = csv.DictWriter(sys.stdout, fieldnames=_COLUMNS, lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

"""Synthetic CNE revisions produced by e2f6424; expected records are separate files."""

import base64
import json
from pathlib import Path

from joseph_api import RevisionRecord

_FIXTURES = Path(__file__).parent / "fixtures" / "cne-legacy"


def restore(name: str, target: Path) -> RevisionRecord:
    target.mkdir(parents=True)
    for relative, data in json.loads((_FIXTURES / f"{name}.json").read_text()).items():
        path = target / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(base64.b64decode(data, validate=True))
    return RevisionRecord.model_validate_json((_FIXTURES / f"{name}-expected.json").read_text())

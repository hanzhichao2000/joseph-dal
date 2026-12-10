import pathlib

ROOT = pathlib.Path(__file__).resolve().parents[1] / "src" / "joseph_dal"
# split so the public repo never holds the contiguous vendor name
TERMS = ("cnequity", "akshare", "vnpy", "t" + "sl")


def test_host_contains_no_provider_literal():
    hits = []
    for path in sorted(ROOT.glob("*.py")):
        text = path.read_text(encoding="utf-8").lower()
        hits += [f"{path.name}: {t}" for t in TERMS if t in text]
    assert not hits, hits


def storage_path_hits(text):
    import ast
    import re

    literals = (node.value for node in ast.walk(ast.parse(text)) if isinstance(node, ast.Constant))
    pattern = (
        r"(?:[A-Z0-9]+_)+(?:CACHE|STORAGE)_(?:PATH|DIR|ROOT)|(?:[a-z0-9_-]+/)+(?:cache|storage)/"
    )
    return [value for value in literals if isinstance(value, str) and re.search(pattern, value)]


def test_host_contains_no_provider_storage_path_literal():
    hits = {path.name: storage_path_hits(path.read_text()) for path in ROOT.glob("*.py")}
    assert not {name: found for name, found in hits.items() if found}


def test_storage_path_guard_detects_fixture():
    assert storage_path_hits("setting = 'EXAMPLE_STORAGE_PATH'")

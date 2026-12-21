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


# Optional provider methods DAL or a consumer probes beyond the declared contract; each becomes
# a registration option. `verified_daily_terms` stays until Mini reads admitted event rows.
KNOWN_OPTIONAL_METHODS = frozenset(
    {"covered_empty", "verified_daily_terms", "offline_session", "partition_digest_equivalence"}
)
# Attributes the declared provider and preflight-source contracts name.
DECLARED_PROVIDER_ATTRIBUTES = frozenset(
    {
        "_admission_memo",
        "_cache_index",
        "_partition_digest_equivalence",
        "_record_cache_access",
        "_register_cache_revision",
        "_retire_corrupt_revision",
        "_start_cache",
        "acquire",
        "auth_source",
        "cache_default",
        "capabilities",
        "capability_id",
        "closed_week_before",
        "closed_week_before_for_revision",
        "compatible",
        "exclusive_scopes",
        "fetch",
        "iter_events",
        "iter_events_scoped",
        "memory_batch",
        "memory_sources",
        "offline_declarations",
        "on_gap",
        "provider_id",
        "published_only",
        "read_policy",
        "receipt_name",
        "rejected_environment_names",
        "requires_expected_record",
        "schema_version",
        "single_revision",
        "source",
        "storage_location_required",
        "transports",
        "work_dir",
    }
)
_PROVIDER_RECEIVER = r"(?:^|\.)(?:provider|offline)$"


def provider_probes(text):
    """Attribute names the source probes on a provider object by literal name."""
    import ast
    import re

    probes = set()
    for node in ast.walk(ast.parse(text)):
        if not isinstance(node, ast.Call) or len(node.args) < 1:
            continue
        func = node.func
        name = func.id if isinstance(func, ast.Name) else getattr(func, "attr", None)
        if name in ("getattr", "hasattr", "getattr_static") and len(node.args) >= 2:
            receiver, literal = node.args[0], node.args[1]
        elif (
            name == "get"
            and isinstance(func, ast.Attribute)
            and isinstance(func.value, ast.Call)
            and getattr(func.value.func, "id", None) == "vars"
            and func.value.args
        ):
            receiver, literal = func.value.args[0], node.args[0]
        else:
            continue
        if (
            isinstance(literal, ast.Constant)
            and isinstance(literal.value, str)
            and re.search(_PROVIDER_RECEIVER, ast.unparse(receiver))
        ):
            probes.add(literal.value)
    return probes


def undeclared_provider_probes(sources):
    known = DECLARED_PROVIDER_ATTRIBUTES | KNOWN_OPTIONAL_METHODS
    return {
        module: sorted(found - known)
        for module, text in sources.items()
        if (found := provider_probes(text)) - known
    }


def test_host_probes_no_undeclared_provider_method():
    sources = {path.name: path.read_text() for path in sorted(ROOT.glob("*.py"))}
    assert undeclared_provider_probes(sources) == {}


def test_known_optional_methods_pass_the_probe_guard():
    text = "\n".join(
        f"getattr(self.registration.provider, {name!r}, None)" for name in KNOWN_OPTIONAL_METHODS
    )
    assert undeclared_provider_probes({"batch.py": text}) == {}


def test_planted_private_provider_method_fails_naming_the_module():
    planted = (
        "def read(provider):\n"
        "    return getattr(provider, '_planted_daily_terms', None)\n"
        "def scoped(self):\n"
        "    return vars(self.registration.provider).get('planted_option') is True\n"
    )
    assert undeclared_provider_probes({"planted.py": planted}) == {
        "planted.py": ["_planted_daily_terms", "planted_option"]
    }

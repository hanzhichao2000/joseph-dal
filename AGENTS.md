# joseph-dal contributor instructions

This repository owns the DAL host, provider protocols, and revision verification.
Discover providers by entry point. Keep provider-specific imports and behavior in plugins; the futures Universe filter is built into DAL and requires explicit activation.
Replay reads pinned revisions. Strict-local admission refuses live transports.

## Local checks

Run from the repository root with Python 3.11 or newer. The development checks match
`.github/workflows/ci.yml`.

```sh
check_dir=$(mktemp -d)
python3 -I .github/check_public.py
uv lock --check
UV_PROJECT_ENVIRONMENT="$check_dir/dev" uv sync --locked --all-packages --extra dev
"$check_dir/dev/bin/ruff" check src tests providers
"$check_dir/dev/bin/ruff" format --check src tests providers
"$check_dir/dev/bin/mypy"
"$check_dir/dev/bin/pytest" -q tests providers/tiingo/tests providers/binance-vision/tests
```

Crypto history tests require Joseph API crypto records. When checking legacy compatibility
with an API release that lacks those records, explicitly set `JOSEPH_TEST_LEGACY_API=1`
for that run. Use a verified compatible API wheel in a separate environment for the full
suite until the coordinated release is available.

Run `pre-commit run --all-files` and `pre-commit run --hook-stage pre-push --all-files`
as in CI. The public file check reads the Git index using Python 3 and Git. Update
`.github/public-files.allow` with file additions and removals. Keep files within 3,000
lines. Include the nonempty public wordlist. Review unpublished material separately.
Keep internal roadmap and tracker details out of public documentation and examples.

Build the host and provider wheels, then install and check them in a separate, fresh
environment outside the source tree.

```sh
for pkg in . ./providers/cnequity ./providers/tiingo ./providers/lake ./providers/akshare ./providers/binance-vision; do
  uv build --wheel --out-dir "$check_dir/wheels" "$pkg"
done
python3 -m venv "$check_dir/clean"
cp tests/installed_universe_scenario.py "$check_dir/scenario.py"
(
  set -e
  cd "$check_dir"
  ./clean/bin/python -m pip install wheels/joseph_dal-*.whl wheels/joseph_dal_cnequity-*.whl wheels/joseph_dal_tiingo-*.whl wheels/joseph_dal_lake-*.whl wheels/joseph_dal_akshare-*.whl wheels/joseph_dal_binance_vision-*.whl
  ./clean/bin/python - <<'PYTHON'
from importlib.metadata import entry_points

from joseph_dal import PROVIDER_ENTRY_POINT_GROUP

plugins = entry_points(group=PROVIDER_ENTRY_POINT_GROUP)
assert all(any(plugin.name == name and callable(plugin.load()) for plugin in plugins)
           for name in ("cnequity", "tiingo"))
assert len([plugin for plugin in plugins if plugin.name.startswith("binance-vision-")]) == 6
import joseph_dal_lake, joseph_dal_akshare  # noqa: F401 - lake's etf-local driver imports both siblings
PYTHON
  ./clean/bin/python scenario.py
)
```

## Dependencies and releases

Downstream repositories declare Joseph dependencies by release tag string
`pkg @ git+<url>@vX.Y.Z`, the same string per upstream within a train's verified combination,
with the resolved full commit SHA in the consumer's `uv.lock`; `@main` only after confirming
against the upstream's remote that it has no tags; before the owner confirms the formal review
the weekly train runs and every release is a patch, and a patch carrying a breaking change is
marked BREAKING in its release pull request and Release notes; a repository not yet released
under this rule may keep its existing declaration until its next release or re-pin. The
dependency policy is the `jeco-dependency-versioning` skill in `joseph-dev`.

The repository is a `uv` workspace: `uv.lock` covers the host and both providers together.
Declare third-party dependencies with `>=` lower bounds; exact versions live in `uv.lock`.
Regenerate the lock in the same change as a dependency edit; CI fails when the lock is stale.

A release is one `release/vX.Y.Z` pull request from `main` that carries the version bump and
any re-pin. After it merges and the `main` CI is green on the merge commit, place the annotated
`vX.Y.Z` tag on that commit and create the GitHub Release with the changes since the previous
tag, the resolved dependency SHAs and the CI run. Bump the patch level when nothing of the API
changed, the minor level for backward-compatible API additions, and the major level for a
breaking change or a large rewrite. Before the formal review every release bumps the patch
level regardless of content. The host and both provider distributions share the repository
tag; bump a distribution's own version when its content or its pins changed. Never push a
version bump to `main` directly.

## Public contributions

- Use `codex/<topic>-<issue number>` for the branch.
- In the public documentation repository only, add new public-layer Markdown files to
  `public-layer.allow` in the same PR and keep each file at or below 200 lines.
- Scan public changes for vendor names, private paths and URLs, credentials, and proprietary
  strategy identifiers. Keep internal roadmap details and evidence out of public files and PR text.
- Record verification commands, results, exact repository SHAs, and CI run links with the
  contribution. Include pinned revision IDs when relevant. Keep raw logs, research evidence,
  and generated reports out of this repository. Follow the public
  evidence and claims contract in the public documentation repository.

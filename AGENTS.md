# joseph-dal contributor instructions

This repository owns the DAL host, provider protocols, and revision verification.
Discover providers by entry point. Keep provider-specific imports and behavior in plugins.
Replay reads pinned revisions. Strict-local admission refuses live transports.

## Local checks

Run from the repository root with Python 3.11 or newer. The development checks match
`.github/workflows/ci.yml`.

```sh
check_dir=$(mktemp -d)
joseph-dev check-keywords keywords/public-boundary.txt .
uv lock --check
UV_PROJECT_ENVIRONMENT="$check_dir/dev" uv sync --locked --all-packages --extra dev
"$check_dir/dev/bin/ruff" check src tests providers
"$check_dir/dev/bin/ruff" format --check src tests providers
"$check_dir/dev/bin/mypy"
"$check_dir/dev/bin/pytest" -q tests providers/tiingo/tests providers/universe-futures/tests
```

The public keyword check uses the installed `joseph-dev` and the publishable wordlist. The public list only catches listed literals, not arbitrary bare vendor names or every
internal hostname. Review for uncovered private material separately.

Run the checker from a clean checkout to reproduce CI. It reads paths from the
Git index and content from the working tree. A run with local changes cannot
verify the staged snapshot.

Build the host and provider wheels, then install and check them in a separate, fresh
environment outside the source tree.

```sh
for pkg in . ./providers/cnequity ./providers/tiingo ./providers/universe-futures; do
  uv build --wheel --out-dir "$check_dir/wheels" "$pkg"
done
python3 -m venv "$check_dir/clean"
cp tests/installed_universe_scenario.py "$check_dir/scenario.py"
(
  set -e
  cd "$check_dir"
  ./clean/bin/python -m pip install wheels/joseph_dal-*.whl wheels/joseph_dal_cnequity-*.whl wheels/joseph_dal_tiingo-*.whl wheels/joseph_dal_universe_futures-*.whl
  ./clean/bin/python - <<'PYTHON'
from importlib.metadata import entry_points

from joseph_dal import PROVIDER_ENTRY_POINT_GROUP

plugins = entry_points(group=PROVIDER_ENTRY_POINT_GROUP)
assert all(any(plugin.name == name and callable(plugin.load()) for plugin in plugins)
           for name in ("cnequity", "tiingo"))
PYTHON
  ./clean/bin/python scenario.py
)
```

## Dependencies and releases

Joseph dependencies are pinned to a full commit SHA, never to a branch or a version range: of a
released upstream tag, or, until the owner confirms the formal review (the dev phase), of a commit
on the upstream's `main` whose `main` CI is green. `pyproject.toml` and
`providers/cnequity/pyproject.toml` both pin `joseph-api`; read the current value in those
manifests and move both together to the same SHA once the upstream tag exists or, in the dev
phase, in an ordinary pull request that records the SHA and the upstream pull request. In the dev
phase no version bump, tag or Release is produced. The dependency policy is the
`jeco-dependency-versioning` skill in `joseph-dev`.

The repository is a `uv` workspace: `uv.lock` covers the host and all three providers together.
Declare third-party dependencies with `>=` lower bounds; exact versions live in `uv.lock`.
Regenerate the lock in the same change as a dependency edit; CI fails when the lock is stale.

A release is one `release/vX.Y.Z` pull request from `main` that carries the version bump and
any re-pin. After it merges and the `main` CI is green on the merge commit, place the annotated
`vX.Y.Z` tag on that commit and create the GitHub Release with the changes since the previous
tag, the resolved dependency SHAs and the CI run. Bump the patch level when nothing of the API
changed, the minor level for backward-compatible API additions, and the major level for a
breaking change or a large rewrite. The host and both provider distributions share the repository
tag; bump a distribution's own version when its content or its pins changed. Never push a
version bump to `main` directly.

## Public contributions

- Use `codex/<topic>-<issue number>` for the branch. Keep planning and coordination in the owning internal
  issue. Public PRs require approval from a private-project lead.
- In `joseph-docs-public` only, add new public-layer Markdown files to `public-layer.allow`
  in the same PR and keep each file at or below 200 lines.
- Scan public changes for vendor names, private paths and URLs, credentials, and proprietary
  strategy identifiers. Keep internal roadmap details and evidence out of public files and PR text.
- Record verification commands, results, exact repository SHAs, and CI run links in the owning
  internal issue. Include the pinned revision IDs when relevant. Keep raw logs, research evidence,
  and generated reports out of this repository. Follow the public
  [evidence and claims contract](https://github.com/hanzhichao2000/joseph-docs-public/blob/main/contracts/evidence-and-claims.md).

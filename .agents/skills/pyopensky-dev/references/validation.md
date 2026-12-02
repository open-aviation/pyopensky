# Validation and contribution workflow

## Reproduce first, then validate in layers

Record the baseline/environment and reproduce a minimal failure before changing
code. Distinguish current evidence from older reports/workarounds. Preserve raw
inputs and unrelated changes.

1. Inspect models and compile with the Trino dialect. Verify FROMs, joins,
   aliases, labels, parameters and bounds for every independent scan. Compilation
   is not execution evidence.
2. Execute synthetic offline cases. Existing SQLite fixtures test values and
   cardinality; Trino compilation checks the target SQL. SQLite alone does not
   prove Trino-specific type/function behaviour. Forbid network in these tests.
3. Compare schemas against independent snapshots. For protocol changes, check
   concrete/custom model typing and execute an independent custom-model query.
4. Only with authorization, use read-only metadata/zero-row probes, then tiny
   bounded samples if needed. Zero-row results do not prove coverage, units or
   every runtime path. Never execute the known unbounded regression or a broad
   COUNT as a test.
5. Test type processors with synthetic nested values and native decoders with
   real frames as well as mocks. Distinguish optional-package absence from a
   broken import; a module need not expose `__version__`.

Cover joined/unjoined queries, predicates/projections, empty/None results,
routes and bounds. For subqueries include historical independent windows,
explicit/implicit correlation, correlate_except/None, nested scopes, aliases,
UNION branches and local JOINs. Assert values/cardinality as well as SQL: a
substring test can miss an extra FROM table after a comma.

Use existing doubles for auth, cache, cancellation and streaming: expiry margins,
rejected-token cleanup, endpoint isolation, retry boundaries, partial failures,
worker cleanup and interruption. Never show credentials or use live queries for
ordinary unit tests. Mark untested endpoint/OAuth/platform paths explicitly.

## Environment and checks

Set preservation flags BEFORE imports and use the repository environment:

```sh
export OPENSKY_CACHE_NO_EXPIRE=1 TRAFFIC_CACHE_NO_EXPIRE=1
uv sync --dev --extra rs1090 --extra cartes --extra pymodes
uv run ruff check
uv run ruff format --check
uv run ty check --error-on-warning src tests
uv lock --check
```

Read `requires-python` in `pyproject.toml` instead of assuming the published
release and checkout have identical floors. Use `uv run`, not a global Python
or unrecorded overlay. Run relevant offline modules first, then the broader
offline suite. An unrestricted pytest run includes network integration tests;
do not start them while claiming an offline check.

Build HTML docs with warnings treated as errors:

```sh
uv run sphinx-build -W -b html docs/source docs/build/html
```

Report when remote intersphinx inventories were disabled.
Agent Skill Markdown stays in `.agents/skills/`;
do not duplicate it into a website guide. Check skill-relative links and any
repository URLs used by docstrings/docs.

On dependency upgrades, reassess new diagnostics before applying old advice.
Fix precise descriptors/types/version contracts rather than excluding files or
adding broad ignores. Include optional decoder paths in typing and native smoke
tests. Check Python/platform support and wheel metadata, not just one interpreter.

## CI, evidence and approval

The push workflow tests the feature head. `pull_request_target` normally checks
out the base; do not present it alone as feature-head evidence, or run untrusted
head code with secrets to fix that. Check SHAs and logs. A green cache job may
have skipped its live step on a cache hit; claim a cold fill only if it ran.

The current CI cache key hashes uv.lock rather than query fixtures/source.
New queries can therefore need cache work even without a new lockfile. A live
service failure can block the matrix. Do not weaken assertions or silently skip
failures to hide unavailable archive examples; refresh verified fixtures and
retain semantic checks.

Keep the library result cache enabled for routine retrieval. Do not casually
set `cached=False` to rerun an investigation; it may delete a result and force
a new live query. If testing fresh-query behaviour, use isolated temporary
cache directories or mocks rather than the user's cache.

Use live checks only with appropriate access/approval. Report physical input
bytes separately from result size. Passing tests/cached integration/zero-row
probes are not a security audit, production performance proof or acceptance of
untested development OAuth.

Before committing, inspect index/worktree and stage only approved source/tests/
docs. Keep credentials, captures, reports, inventories, tools and local issue
trackers out. Preserve unrelated work and never commit directly to master/main.
Commit/push/merge need applicable explicit approval. Version bump, tag, release
and PyPI publication are distinct actions, not implied by merge approval.

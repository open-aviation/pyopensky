---
name: pyopensky-dev
description: Develop and review PyOpenSky. Read before modifying SQL generation, source schemas or history methods, authentication, caching, cancellation, decoders, dependency compatibility, tests or CI. Preserve public query composition and source-native semantics; validate offline before authorized live probes.
---

# PyOpenSky development workflows

Read repository `agents.md` first. Before changing public query behaviour, also read the querying skill (`pyopensky`) and its references.

- `references/development.md` — architecture, API contracts, schema/source additions and SQLAlchemy query semantics.
- `references/validation.md` — regression-first testing, safe live validation, dependency/CI checks and contribution boundaries.

## Operating rules

- Inspect current source, tests and documentation. Reproduce the defect against the actual baseline; inherited reports are leads, not proof.
- Preserve the provided query/download/cache facilities. Do not add a second transport, auth stack, cache or postprocessing framework to solve a local problem.
- Preserve public composition, source-native names/units, sparse fields and None/empty-result contracts. Put trajectory postprocessing in traffic, with an explicit source-aware adapter when necessary.
- Prefer existing functions: they already apply time and partition bounds (usually `hour`, `day` for flights). New/custom scans need their own bounds; alias adaptation must not introduce unbounded physical flight-table scans or rewrite independent subqueries. Keep `cached=True` unless a specific refresh is justified and approved.
- Test query semantics with synthetic data and compiled Trino SQL before requesting live access. Never execute a known unbounded regression query on production.
- Cover optional decoder paths in typing/tests. Fix contracts precisely instead of excluding files or adding broad attribute suppressions.
- Set cache-preservation environment flags before imports; run Python with `uv run`.
- Keep unrelated source/staged changes, raw data, caches and local analysis artifacts intact. No commit, push, merge, version bump, tag or release without the applicable explicit approval. Committing a fix does not authorize publishing it.

These Markdown references are agent-facing repository guidance, not a website guide. Without a checkout, fetch the [developer skill](https://github.com/open-aviation/pyopensky/blob/master/.agents/skills/pyopensky-dev/SKILL.md) and its relative files from the appropriate revision. Keep reusable guidance evidence-based; store task-specific investigations outside the skill.

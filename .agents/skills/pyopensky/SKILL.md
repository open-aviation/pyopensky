---
name: pyopensky
description: Write and operate OpenSky queries with PyOpenSky. Read before choosing tables, downloading flight/state-vector/raw/ADS-C/MLAT/DF18 data, composing SQLAlchemy expressions or subqueries, or planning cached, bounded and restartable Trino downloads. Use traffic for postprocessing.
---

# PyOpenSky querying workflows

Read the relevant references **before constructing or executing a query**:

- `references/querying.md` — provided methods first; automatic hour/day bounds; keys required only when writing custom scans. Read first for every new query.
- `references/sources.md` — Python schema definitions, identifiers, native units, sparse fields, timestamps and version boundaries.
- `references/downloads.md` — credential configuration, built-in caching, bounded downloads, monitoring, cancellation, retained outputs and traffic postprocessing.

## Operating rules

- **Use the provided functions first.** `history()`, `history_adsc()`, `history_mlat()`, `history_df18()`, `rawdata()`, `flarm()` and `flightlist()` already construct time and partition predicates from start/stop. The partition key is usually **`hour`**; flight tables use **`day`**. Do not reproduce these checks or bounds around a normal helper call.
- Use `Trino.query()` only when the provided functions cannot express the requirement. Unlike the helpers, it does not add bounds: each custom scan, including independent inner scans, needs its own observation/flight-time AND hour/day predicates. Use the actual model's identity field (`icao24`, source `hex`, or DF18 `address`).
- **Leave `cached=True` (the default). It should almost never be set to False.** Do not bypass the cache to retry, inspect or validate an already downloaded query. `cached=False` can delete the matching cache file and force another live query; use it only for a specifically justified, user-approved refresh. Do not implement a second cache, transport, retry loop or token-refresh mechanism.
- A bounding box, airport, callsign, aircraft filter or LIMIT does not replace partition bounds or guarantee a cheap scan. Inspect custom SQL before execution; expensive validation queries also need bounds and authorization.
- Read `src/pyopensky/schema.py` (and `schema_dev.py` for experimental DF18) before inventing fields or types. Use the default result columns for ordinary downloads; `selected_columns` is an available option for a demonstrated projection/aggregation need, not a routine recommendation.
- Check the installed version and actual signatures. Merged code is not necessarily released; do not silently replace the user's environment to make an example work.
- Help users configure credentials in PyOpenSky's `settings.conf` rather than defaulting to browser login for routine production JWT access. Follow `references/downloads.md`; keep secrets out of chat/logs and let the existing client acquire/refresh JWTs. Other endpoints may require OAuth; do not start an unexpected browser flow.
- Inspect retained files first. Preserve raw observations and native units; do not silently normalize, thin, deduplicate, fill, resample or redownload them.
- After downloading, use [traffic](https://traffic-viz.github.io/) and its Agent Skill for ALL trajectory postprocessing: source-aware adaptation, segmentation, filtering, resampling, events, analysis and maps. Check adapter support and units; not every PyOpenSky source has a traffic wrapper.
- Run Python through `uv run script.py` (or `uv run -`), not a global interpreter. Reuse the project's environment.
- Keep reusable procedures here and dataset-specific queries/manifests in the user's project. Report exact output paths, coverage, schema, query IDs, validation evidence and untested assumptions.

## Scope and discovery

PyOpenSky retrieves pandas DataFrames; it is not a trajectory-cleaning framework. For library changes, also read the `pyopensky-dev` skill.

These Markdown files are agent-facing repository guidance, not a website guide. Without a checkout, fetch the [query skill](https://github.com/open-aviation/pyopensky/blob/master/.agents/skills/pyopensky/SKILL.md) and its relative references from the appropriate repository revision; do not assume master matches the installed package.

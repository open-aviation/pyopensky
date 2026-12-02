# Downloads, caching and postprocessing

## Help configure credentials before relying on browser login

For routine production access using JWT, suggest putting credentials in
PyOpenSky's **`settings.conf`**, rather than repeatedly relying on a browser
login. Help the user complete the setup, not just react to an authentication
error. Read `docs/source/credentials.rst` and `src/pyopensky/config.py` for the
current configuration contract.

1. Establish which endpoint/authentication mode they intend to use and whether
   OpenSky has granted their account historical-data access. Explain how to
   request it if needed; credentials alone do not grant database permissions.
2. Locate the file using `pyopensky.config.opensky_config_file` (or its parent
   `opensky_config_dir`), not a guessed OS-specific path. Set cache-preservation
   flags before diagnostic imports. Print the path, never credential values.
3. Ask the user to enter their credentials locally in that file. Do not ask for
   passwords or JWTs in chat, write them to scripts, or overwrite existing
   settings. Restrict access to the file appropriately.

The standard shared credential fields are:

```ini
[default]
username = YOUR_OPENSKY_USERNAME
password = YOUR_OPENSKY_PASSWORD
```

The current code also accepts a Trino-specific section when separate credentials
are needed:

```ini
[trino]
username = YOUR_TRINO_USERNAME
password = YOUR_TRINO_PASSWORD
```

`client_id` and `client_secret` in `[default]` are for the REST API, not a
substitute for the Trino username/password fields. Trino-specific settings and
environment variables can take precedence over shared defaults; fallback can
also use traffic configuration and environment variables. Inspect the current
resolution code without exposing secrets instead of overwriting a working setup.
Configuration/credential values are read during import; restart the relevant
process after editing them.

When JWT access is detected or intended, shepherd the user through this setup:
check that required values are present (not their contents), explain rejected
credentials versus missing database permissions, and direct them back to account
activation/settings as appropriate. Let `Trino` acquire, refresh and retry tokens
through its implemented flow. Do not paste a JWT into code or create another
token-refresh loop. The client can fall back to browser OAuth if JWT setup fails;
explain the cause rather than repeatedly triggering an unexpected browser.

Use `Trino(host=..., catalog=..., schema=..., auth=...)` and existing credentials.
Other endpoints may genuinely require interactive OAuth; do not force JWT there.
Explain and obtain approval before interactive login or a large live scan.

## Reuse the client and leave the cache enabled

`Trino.query()` already supplies transport, retries, streaming, progress, query
URLs, cancellation and result caching. The convenience functions reuse it.
Do not reproduce these with requests/httpx, direct cursor loops, a second cache
or custom signal handlers. Check the installed version before relying on newer
progress/cancellation behaviour.

**Keep `cached=True`, its default. This parameter should almost never be False.**
An existing cached result should be reused for retries, inspection and routine
validation. Set `cached=False` only for a specifically justified, user-approved
fresh download: it can DELETE the matching prior cache file as well as bypass
it. Do not use it as a generic debugging switch.

Current cache keys include compiled SQL/parameters and endpoint/catalog/schema;
non-default session properties are also included. Results are cached only once
the entire result arrives. Streaming is not partial-result resume or a
constant-memory DataFrame pipeline: budget memory for the complete result.

Imports can purge expired caches. Before tests/diagnostics that must preserve
existing files, set `OPENSKY_CACHE_NO_EXPIRE=1` (and
`TRAFFIC_CACHE_NO_EXPIRE=1` when traffic is involved). Inspect cache configuration
instead of assuming a path/retention policy. Never delete caches or raw files
without authorization.

## Restartable outputs, not another cache

Inspect existing output and requested coverage before downloading. Choose call
size from a representative sample, available memory/disk and restart cost.
Daily files are a starting point, not a universal rule. Hourly partition bounds
do not split a history call into hourly requests. Do not thin observations at
download to compensate for an oversized query.

Keep raw date/window-named files separate from derived outputs. A small project
manifest can record source, endpoint, window, filters, code/library revision,
units, query IDs and completed outputs. Record valid empty intervals explicitly:
convenience methods can return None; `query()` returns an empty DataFrame. Do not
retry a valid empty result indefinitely or fabricate placeholder trajectories.

Write to a temporary path, validate, then atomically promote it. Resume only if
schema, provenance and coverage match; existence alone is not completion. Raw
output files are application records, not another query cache.

## Monitoring and cancellation

Report the emitted query URL/ID. Distinguish server work/input bytes, returned
rows, downloading and completed local output. Server progress does not predict
the end of a streaming download.

Run long jobs on an approved machine that stays up, detached from fragile
sessions, with a run-owned PID and log. Avoid broad pkill patterns. In current
code, Ctrl-C/SIGTERM can cancel an active server query; SIGKILL cannot run
cleanup. Verify the server stopped rather than inferring it from a dead process.
For leftovers, use an endpoint/auth-aware operational tool or the Trino UI with
explicit authorization and precise ownership. Do not cancel all of a user's
queries or blindly copy a production-only helper accessing private JWT state.

## Validation and the traffic handoff

Check path, metadata/row count, schema, correct identifier fields, coverage and
task-relevant nulls. Start with Parquet metadata and bounded column/sample reads,
not loading gigabytes merely to inspect them. Sparse optional fields are not
automatically corruption. Flight counts and sampling cadence require actual
trajectory/operation semantics, not just successful download checks.

Use **[traffic](https://traffic-viz.github.io/)** for all trajectory
postprocessing after download. Its [OpenSky guide](https://traffic-viz.github.io/data_sources/opensky_db.html)
covers native retrieval workflows. Read the installed traffic Agent Skill (or
`.agents/skills/traffic/SKILL.md` in the traffic checkout) before adapting,
segmenting, filtering, resampling, extracting events or plotting.

Load retained formats with `Traffic.from_file()` where supported, or use an
actual source-aware adapter. Preserve provenance and native-unit semantics.
Use Traffic/Flight operations rather than pandas grouping, custom interpolation
or manual map primitives. Do not silently fetch missing observations from a
derived-processing stage.

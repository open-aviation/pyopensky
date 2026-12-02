# Query methods and required keys

## Start with the provided functions

Use `Trino` for historical downloads. Prefer `flightlist()` for flight metadata,
`history()` for ADS-B state vectors, `history_adsc()` for ADS-C data,
`history_mlat()` for MLAT data, `history_df18()` for DF18, `rawdata()` for
supported raw Mode S tables, and `flarm()` for raw FLARM. ADS-C and MLAT are
sources; their history functions are convenient ways to download their data,
not separate kinds of "simplified" data. Check the Python models if a task needs
fields beyond the helpers' returned columns.

Use the supported `rebuild()`/decoder facilities when message decoding is part
of retrieval. Do not write another decoder. Use `REST` for its supported REST
endpoints, not as a historical Trino substitute.

**Most partitions use `hour`; flight tables use `day`.** The provided functions
already build and apply the corresponding time/partition predicates from
`start` and `stop`. Use them rather than rebuilding those checks in application
code. The explicit-key recipes below are for custom scans through `query()`,
not extra work required around normal helper calls.

Check actual signatures. ADS-C, MLAT and DF18 helpers do not accept receiver or
flight-join options. Do not pass obsolete `other_params` or `date_delta`, assume
unknown kwargs are implemented, or assume traffic wraps every PyOpenSky method.

For an ordinary download, keep the default result columns and default cache:

```python
from pyopensky.schema import StateVectorsData4 as SV
from pyopensky.trino import Trino

data = Trino().history(
    "2025-04-07 07:40",
    "2025-04-07 07:43",
    SV.onground == False,
    icao24="38ed1b",
)
if data is not None:
    data.to_parquet("raw-state-vectors.parquet")
```

`selected_columns` exists for a specific projection or aggregate requirement.
Do not add it routinely: dropping fields can make downstream use harder without
solving partition-scan cost. The functions already cache results; leave
**`cached=True`**. Do not wrap them in a second cache, HTTP client, connection
factory or token-refresh implementation.

## Keys required when a custom scan is really necessary

Read `src/pyopensky/schema.py` and `src/pyopensky/schema_dev.py`; the model fields
and SQLAlchemy types are already defined there. For each direct `query()` scan:

- `StateVectorsData4`: observation `time` AND partition `hour`; identifier `icao24`.
- `ReadsbAdscStateVectors` / `ReadsbMlatStateVectors`: `time` AND `hour`; `icao24`.
- `ReadsbAdscState` / `ReadsbMlatState`: `time` AND `hour`; source `hex`, not a nonexistent `icao24` column.
- Raw Mode S models (ACAS, all-call, identification, operational status, position, rollcall replies and velocity): `mintime` AND `hour`; `icao24`. `maxtime` is not a partition key.
- `Df18Data4`: `mintime` AND `hour`; `address`. Retain `cf` and `addresstype` when interpreting it.
- `FlightsData4` / `FlightsData5`: the intended flight-time condition (`firstseen`, `lastseen` or explicit interval overlap) AND `day`; `icao24`. `flightlist()` filters firstseen with a departure-airport filter and otherwise lastseen, including routes-only requests. Do not silently substitute overlap semantics.
- `FlarmRaw`: `timestamp` AND `hour`; receiver field `sensorname`. Do not invent a decoded aircraft `icao24` field in this model.

Time/partition predicates constrain scans. Aircraft, route, address, receiver
and geographic filters are task-specific selectors, not mandatory restrictions
for every download. A partition key is not a unique observation ID.

A custom half-open hourly scan needs `time >= start`, `time < stop`,
`hour >= start.floor("1h")` and `hour < stop.ceil("1h")`. Substitute `mintime`
or `timestamp` as appropriate. For daily scans, use corresponding day bounds.
Reject reversed windows. Do not assume identical helper endpoint inclusion:
legacy `history()`, `rawdata()` and `flarm()` include stop; the three
source-specific history helpers exclude it. Define chunk boundaries explicitly
rather than silently deduplicating results.

## ADS-C: simple helper first, custom payload only if needed

For ordinary ADS-C retrieval, the existing helper is sufficient; it supplies the
bounds and uses the built-in cache:

```python
from pyopensky.trino import Trino

data = Trino().history_adsc(
    "2025-04-07 07:40", "2025-04-07 07:43", icao24="38ed1b"
)
```

Only if the task needs a full-payload field such as `seen_pos`, which is not in
the helper's result, use the existing full model with `query()`:

```python
import pandas as pd
from sqlalchemy import select
from pyopensky.schema import ReadsbAdscState as Source
from pyopensky.trino import Trino

start = pd.Timestamp("2025-04-07 07:40Z")
stop = pd.Timestamp("2025-04-07 07:43Z")
statement = select(Source.time, Source.hex, Source.seen_pos).where(
    Source.time >= start,
    Source.time < stop,
    Source.hour >= start.floor("1h"),
    Source.hour < stop.ceil("1h"),
    Source.hex == "38ed1b",
)
# Inspect before executing; no database access occurs here.
print(statement)
# data = Trino().query(statement)  # Existing transport and default cache.
```

Independent inner scans need their OWN observation-time and partition bounds.
The convenience method's bounded flight alias constrains that flight scan, not
other state-vector/message scans inside your subqueries. Flight-overlap queries
may need an earlier departure partition window: use actual `day` semantics and
operation coverage rather than blindly clipping to the state-vector window.

## Composition, cost and acceptance

Pass SQLAlchemy conditions positionally. Use mapped attributes, labels and
functions rather than interpolating untrusted SQL strings. `history()` supports
composed projections when needed and adapts flight expressions to its bounded
join. Explicit `correlate(FlightsData4)` can request it; implicit correlation
follows an existing immediate outer binding. Independent subqueries, local
bindings, aliases and `correlate(None)` must retain their intended scope.
See `docs/source/trino_advanced.rst` for the detailed correlation examples.

Use `routes=[(departure, arrival), ...]` for exact directed pairs. Separate
airport lists admit Cartesian combinations; per-route loops repeat scans.
`history()` clips state vectors to the requested window rather than retrieving
complete overnight flights.

One history call submits one query for its whole window, not per hour. A small
box or LIMIT does not guarantee little input scanning. Measure scan statistics
separately from returned rows and download bytes. Do not routinely narrow the
selected columns merely as a presumed scan optimization.

Validate cheaply first: model metadata and compiled Trino SQL, then offline
synthetic cases if needed. A zero-row probe or tiny bounded live sample requires
appropriate authorization. `LIMIT 0` tests shape/planning, not coverage, units
or all runtime behaviour. Avoid broad COUNT or EXPLAIN ANALYZE for validation.

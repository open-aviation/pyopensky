# Source semantics and compatibility

## Read the Python models, not a second schema specification

The fields and types already live in **`src/pyopensky/schema.py`**; experimental
DF18 is in **`src/pyopensky/schema_dev.py`**. Read the actual classes and column
docstrings before choosing fields, identifying partition keys or interpreting
values. `src/pyopensky/trino.py` defines helper signatures and which model each
function uses. Do not invent another schema or infer it from sample column names.

`history_adsc()` and `history_mlat()` are convenient functions for downloading
ADS-C and MLAT data. Their current implementation uses the `ReadsbAdscStateVectors`
and `ReadsbMlatStateVectors` models; the full `ReadsbAdscState` and
`ReadsbMlatState` models expose additional source fields. This distinction is an
implementation/schema detail, not a reason to describe ADS-C/MLAT themselves as
"simplified views" or send ordinary downloads straight to custom SQL.

## Check the actual version and capabilities

Verify the installed distribution, checkout and method signatures. Read the
Python requirement from `pyproject.toml` and check actual capabilities rather
than keeping historical version comparisons here. A checkout's version string
alone does not prove that its code matches a released wheel. Do not silently
replace the user's environment.

`history_df18()` is the canonical new name; unreleased `df18_messages()` has no
compatibility alias. Endpoint availability/permissions can differ. The model in
`schema_dev.py` remains experimental.

## Interpret fields without inventing observations

PyOpenSky preserves source-native names and measurement units. The Python models
are the source of truth; these reminders highlight differences that are easy to
miss when similarly named columns appear together:

- ADS-B `StateVectorsData4`: altitudes in metres, velocity and vertical rate in metres/second, angles in degrees.
- ADS-C readsb models: altitude in feet, speed in knots, vertical rate in feet/minute. Returned `baroaltitude`, `velocity` and `vertrate` names do NOT imply ADS-B units.
- MLAT helper model: `time`, `icao24`, `lat`, `lon`, `hour`. Do not synthesize altitude, speed or callsign. The full model also exposes source `hex` and `messages`.
- DF18: retain address classification and message kind; do not identify every `address` as an ICAO24 transponder or assume uniform altitude/speed semantics across message kinds. Check metadata before conversion.
- Raw models: retain reception/aggregation fields and use supported decoder facilities. ORM `hour`/`day` primary-key hints are NOT evidence of observation uniqueness.

Inspect result dtypes. Integer timestamp decorators return UTC pandas timestamps
(SQL NULL becomes NaT); floating observation columns such as readsb `time` and
raw-message `mintime` retain fractional epoch seconds. Do not guess epoch units,
truncate fractions, or add redundant epoch columns.

Record time, last contact and position-update time differ. ADS-C `seen` and
`seen_pos` are ages in seconds; `gps_ok_before` is epoch seconds. If freshness
analysis needs fields not returned by the helper, query the full model with its
own bounds. Preserve nullable arrays and nested `last_position`. No automatic
freshness correction or resampling takes place.

Assume observations are usable unless inspection demonstrates a concrete issue.
Do not speculatively strip callsigns, normalize identifiers, cast, fill positions,
filter coordinates or deduplicate. Reuse implemented field/filter handling;
explain any observed problem and its narrowly scoped correction downstream.

## Hand off to traffic

Retain raw results and provenance, then use [traffic](https://traffic-viz.github.io/)
and its Agent Skill (`.agents/skills/traffic/SKILL.md` in the traffic checkout,
or the installed skill) for all trajectory postprocessing. Check actual adapter
support and define any
source-specific conversion once at that boundary. In particular, do not pass
ADS-C aviation-unit values through a generic ADS-B SI conversion or assume a
traffic wrapper exists for every new method.

For raw data requiring decoding, use supported PyOpenSky decoder/rebuild APIs,
then Traffic/Flight operations. Retaining/inspecting raw DataFrames is not a
reason to create another trajectory-processing framework here.

# Developing query and source contracts

## Architecture and reuse

Inspect the current code rather than maintaining another specification:

- `src/pyopensky/api.py`: backend contracts.
- `src/pyopensky/trino.py`: query construction, transport and lifecycle.
- `src/pyopensky/schema.py` / `schema_dev.py`: modeled fields, SQLAlchemy types and source semantics.
- `src/pyopensky/config.py`: credentials, configuration resolution and cache handling.
- `src/pyopensky/decoders/` and `rebuild.py`: supported message decoding.
- REST/S3 implementations when changing those backends; do not extrapolate Trino behaviour to them.

Reuse provided functions and `Trino.query()` for execution/caching. Existing
helpers apply time/partition bounds (usually `hour`, `day` for flights); reuse
the bounded helper where appropriate rather than reproducing checks. Keep
`cached=True` by default, not a second cache or transport.

Expose only filters supported by the actual source schema. Do not swallow
unsupported kwargs, invent fields, or force new sources through ADS-B assumptions.
Generic query() returns a DataFrame; convenience methods can return None for no
matching rows. Preserve that distinction and endpoint inclusion unless an API
change is explicitly agreed/documented.

Read the query skill's required-key/source references before changing generation.
Windows, partitions, identifiers, native units, nullable/nested fields and
sparse outputs are public contracts. Post-download trajectory operations belong
in traffic with an explicit source-aware adapter, not another cleaning framework.

## SQLAlchemy composition and scope

Use SQLAlchemy expression coercion/normalization and adapters, not assumptions
about one expression shape. Labels, functions, mapped descriptors, scalar
subqueries and EXISTS are legitimate compositions. Assuming every projection
has `.class_` or `__clause_element__()` caused a real regression. Use appropriate
public expression interfaces in annotations.

Reference the bounded flight join instead of adding another physical flight
table. Preserve route pairs, requested-window clipping, flight bounds and labels.
Check projections as well as WHERE conditions when inferring joins.

Correlation is lexical, not "replace every flight column recursively":

- Explicit `correlate(FlightsData4)` can refer to the bounded outer alias and request its join, including across intervening SELECTs.
- Implicit correlation follows the immediate existing outer SELECT binding; a UNION wrapper does not add a SELECT scope.
- `correlate(None)`, `correlate_except()` and independent queries retain their SQLAlchemy meanings and their own time/partition predicates.
- A local physical flight table shadows the outer binding; a differently aliased table does not. A local explicit JOIN cannot be partially removed by correlation.

Three private SQLAlchemy correlation metadata reads are currently isolated in
one helper because no public introspection API exists. Do not spread them through
the builder or suppress compatibility failures. Keep them covered on upgrades.

## Schemas and new functions

Read the existing Python models first. For additions, obtain independent schema
evidence (authorized metadata or a retained snapshot): table/view names, fields,
SQL types, widths, nullability, nested shape, partitions, identity semantics, row
grain and units. Do not generate the expected schema from the tested model.
Compatibility views and backing stores can differ.

Preserve sparse fields. ORM primary-key hints do not justify deduplication.
RawTable describes a mapped model CLASS as an object exposing SQL descriptors,
not a record instance. Preserve support for independent/custom models, not only
a union of built-ins.

Check timestamp bind/results, fractions, timezones and NULL/NaT handling rather
than enforcing a universal representation. Validate ROW/ARRAY decoding with
synthetic values; column names alone do not prove compatibility.

A new function should reuse execution/cache facilities and implement supported
filters, time/partition predicates, limits and optional projections. Document
native units, endpoint inclusion, identifiers, missing fields, permissions,
experimental status and access to extra source fields. Do not imply traffic
already wraps it. Keep ordinary usage examples simple: provided function,
default result columns, default cache.

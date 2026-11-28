"""Offline source-specific history retrieval, units and query safety."""

import json
import sys
from dataclasses import dataclass
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any, Iterator
from unittest.mock import Mock

import pytest
from sqlalchemy import (
    Column,
    Double,
    Integer,
    MetaData,
    Select,
    SmallInteger,
    String,
    Table,
    TextClause,
    create_engine,
    func,
    select,
)
from trino.sqlalchemy.dialect import TrinoDialect

import pandas as pd
from pyopensky.schema import (
    ReadsbAdscStateVectors,
    ReadsbMlatStateVectors,
    StateVectorsData4,
)
from pyopensky.schema_dev import Df18Data4
from pyopensky.time import to_datetime
from pyopensky.trino import Trino

START = "2026-11-01"
STOP = "2026-11-01 01:00"
READSB = json.loads(
    (Path(__file__).parent / "data" / "readsb_schema.json").read_text()
)
TYPES = {
    "double": Double,
    "integer": Integer,
    "bigint": Integer,
    "varchar": String,
}
SOURCES = [
    ("history_adsc", ReadsbAdscStateVectors, "time", "icao24"),
    ("history_mlat", ReadsbMlatStateVectors, "time", "icao24"),
    ("history_df18", Df18Data4, "mintime", "address"),
]


class OfflineTrino(Trino):
    def __init__(self) -> None:
        super().__init__()
        self.database = create_engine("sqlite://").execution_options(
            compiled_cache=None
        )
        self.statements: list[Select[*tuple[Any, ...]]] = []
        self.options: list[tuple[bool, bool]] = []

    def query(
        self,
        query: str | TextClause | Select[*tuple[Any, ...]],
        cached: bool = True,
        compress: bool = False,
    ) -> pd.DataFrame:
        assert isinstance(query, Select)
        self.statements.append(query)
        self.options.append((cached, compress))
        with self.database.connect() as connection:
            result = connection.execute(query)
            return pd.DataFrame(result.fetchall(), columns=list(result.keys()))


@dataclass
class Source:
    client: OfflineTrino
    model: Any
    method: str
    time: str
    identifier: str

    def history(
        self, start: Any = START, stop: Any = STOP, *args: Any, **kwargs: Any
    ) -> Any:
        return getattr(self.client, self.method)(start, stop, *args, **kwargs)


@pytest.fixture(params=SOURCES, ids=[item[0] for item in SOURCES])
def source(
    request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch
) -> Iterator[Source]:
    def no_network(*args: Any, **kwargs: Any) -> None:
        pytest.fail("Offline history tests must not connect to OpenSky")

    monkeypatch.setattr(Trino, "connect", no_network)
    method, model, time, identifier = request.param
    client = OfflineTrino()
    if model is Df18Data4:
        # Intentionally includes a server field absent from the partial model.
        columns = {
            "mintime": Double,
            "maxtime": Double,
            "address": String,
            "addresstype": String,
            "cf": SmallInteger,
            "msgkind": String,
            "callsign": String,
            "lat": Double,
            "lon": Double,
            "alt": Double,
            "groundspeed": Double,
            "hour": Integer,
            "unmodeled": String,
        }
    else:
        columns = {
            name: TYPES[kind]
            for name, kind in READSB[model.__tablename__].items()
        }
    table = Table(
        model.__tablename__,
        MetaData(),
        *(Column(name, kind) for name, kind in columns.items()),
    )
    table.metadata.create_all(client.database)
    epoch = int(to_datetime(START).timestamp())
    rows = []
    for index, offset in enumerate([0, 0.125, 600, 3600, 86400]):
        row: dict[str, Any] = dict.fromkeys(columns)
        row.update(
            {
                time: epoch + offset,
                identifier: ["abc001", "abc002", "abc001", "abc003", "abc001"][
                    index
                ],
                "lat": None if index == 2 else 48.0 + index,
                "lon": None if index == 2 else 1.0 + index,
                "hour": epoch + int(offset // 3600) * 3600,
            }
        )
        callsign = ["FIRST", "SECOND", "FIRST", "AFTER", "NEXT"][index]
        if model is ReadsbAdscStateVectors:
            row.update(
                callsign=callsign,
                velocity=450.5,
                vertrate=-640.0,
                baroaltitude=35000.0,
            )
        elif model is Df18Data4:
            row.update(
                maxtime=epoch + offset + 0.05,
                addresstype="ICAO",
                cf=[0, 2, 6, 0, 0][index],
                msgkind=[
                    "position",
                    "identification",
                    "velocity",
                    "position",
                    "position",
                ][index],
                callsign=callsign.ljust(8),
                alt=12345.5,
                groundspeed=222.25,
                unmodeled="preserved",
            )
        rows.append(row)
    with client.database.begin() as connection:
        connection.execute(table.insert(), rows)
    try:
        yield Source(client, model, method, time, identifier)
    finally:
        client.database.dispose()


def test_default_projection_and_native_values(source: Source) -> None:
    result = source.history(cached=False, compress=True)
    assert result is not None
    assert (
        len(result) == 3
    )  # NULL positions and repeated addresses are retained.
    assert result[source.time].tolist() == [
        to_datetime(START).timestamp() + offset for offset in [0, 0.125, 600]
    ]
    assert source.client.options == [(False, True)]
    if source.model is ReadsbAdscStateVectors:
        assert result.velocity.tolist() == [450.5] * 3
        assert result.vertrate.tolist() == [-640.0] * 3
        assert result.baroaltitude.tolist() == [35000.0] * 3
    elif source.model is Df18Data4:
        assert result.alt.tolist() == [12345.5] * 3
        assert result.groundspeed.tolist() == [222.25] * 3
        assert result.unmodeled.tolist() == ["preserved"] * 3
    else:
        assert list(result.columns) == ["time", "icao24", "lat", "lon", "hour"]


def test_half_open_window_and_hour_partitions(source: Source) -> None:
    result = source.history(stop="2026-11-01 00:10")
    assert len(result) == 2
    sql = str(
        source.client.statements[-1].compile(
            dialect=TrinoDialect(), compile_kwargs={"literal_binds": True}
        )
    )
    name = source.model.__tablename__
    epoch = int(to_datetime(START).timestamp())
    assert f"{name}.{source.time} >= {epoch}" in sql
    assert f"{name}.{source.time} < {epoch + 600}" in sql
    assert f"{name}.hour >= {epoch}" in sql
    assert f"{name}.hour < {epoch + 3600}" in sql


def test_default_stop_is_one_day_later(source: Source) -> None:
    assert len(source.history(stop=None)) == 4


@pytest.mark.parametrize("identifier", ["ABC001", ["ABC001"]])
def test_identifier_filters(source: Source, identifier: Any) -> None:
    result = source.history(**{source.identifier: identifier})
    assert len(result) == 2
    assert set(result[source.identifier]) == {"abc001"}


def test_empty_identifiers_return_none(source: Source) -> None:
    assert source.history(**{source.identifier: []}) is None


def test_single_identifier_wildcard(source: Source) -> None:
    assert len(source.history(**{source.identifier: "abc00%"})) == 3


def test_identifier_lists_do_not_expand_wildcards(source: Source) -> None:
    assert source.history(**{source.identifier: ["abc00%"]}) is None


@pytest.mark.parametrize(
    "bounds",
    [(0.0, 47.5, 2.5, 49.5), SimpleNamespace(bounds=(0.0, 47.5, 2.5, 49.5))],
)
def test_geographic_bounds(source: Source, bounds: Any) -> None:
    result = source.history(bounds=bounds)
    assert len(result) == 2
    assert result.lat.notna().all()


def test_place_name_bounds(
    source: Source, monkeypatch: pytest.MonkeyPatch
) -> None:
    lookup = Mock(return_value=SimpleNamespace(bounds=(0.0, 47.5, 2.5, 49.5)))
    osm = ModuleType("cartes.osm")
    setattr(osm, "Nominatim", SimpleNamespace(search=lookup))
    monkeypatch.setitem(sys.modules, "cartes", ModuleType("cartes"))
    monkeypatch.setitem(sys.modules, "cartes.osm", osm)
    assert len(source.history(bounds="example")) == 2
    lookup.assert_called_once_with("example")


def test_unknown_place_fails_before_query(
    source: Source, monkeypatch: pytest.MonkeyPatch
) -> None:
    osm = ModuleType("cartes.osm")
    setattr(osm, "Nominatim", SimpleNamespace(search=Mock(return_value=None)))
    monkeypatch.setitem(sys.modules, "cartes", ModuleType("cartes"))
    monkeypatch.setitem(sys.modules, "cartes.osm", osm)
    with pytest.raises(RuntimeError, match=r"missing.*not found"):
        source.history(bounds="missing")
    assert not source.client.statements


@pytest.mark.parametrize("qualified", [False, True])
def test_selected_columns_and_limit(source: Source, qualified: bool) -> None:
    name = f"{source.model.__name__}.lat" if qualified else "lat"
    result = source.history(limit=1, selected_columns=(source.time, name))
    assert len(result) == 1
    assert list(result.columns) == [source.time, "lat"]


def test_schema_attributes_labels_and_functions(source: Source) -> None:
    result = source.history(
        selected_columns=(getattr(source.model, source.time).label("observed"),)
    )
    assert len(result) == 3
    assert list(result.columns) == ["observed"]
    result = source.history(
        selected_columns=(func.count(source.model.lat).label("positions"),)
    )
    assert result.positions.iloc[0] == 2


def test_conditions_restrict_observations(source: Source) -> None:
    assert len(source.history(START, STOP, source.model.lat > 48.5)) == 1


def test_independent_subquery_is_preserved(source: Source) -> None:
    address = getattr(source.model, source.identifier)
    condition = address.in_(select(address).where(source.model.hour == START))
    assert len(source.history(START, STOP, condition)) == 3


@pytest.mark.parametrize("selection", [False, True])
def test_foreign_table_references_are_rejected(
    source: Source, selection: bool
) -> None:
    with pytest.raises(ValueError, match=r"use query.*for joins"):
        if selection:
            source.history(selected_columns=(StateVectorsData4.lat,))
        else:
            source.history(START, STOP, StateVectorsData4.lat > 0)
    assert not source.client.statements


@pytest.mark.parametrize("column", ["missing", "Other.lat"])
def test_invalid_columns_fail_before_query(source: Source, column: str) -> None:
    with pytest.raises(ValueError, match="Unknown column"):
        source.history(selected_columns=(column,))
    assert not source.client.statements


@pytest.mark.parametrize(
    "keyword", ["serials", "airport", "routes", "time_buffer"]
)
def test_unsupported_options_are_not_silently_ignored(
    source: Source, keyword: str
) -> None:
    with pytest.raises(TypeError, match="unexpected keyword"):
        source.history(**{keyword: "unsupported"})
    assert not source.client.statements


@pytest.mark.parametrize("callsign", ["FIRST", "FIR%", ["FIRST"]])
def test_callsign_filter(source: Source, callsign: Any) -> None:
    if source.model is ReadsbMlatStateVectors:
        with pytest.raises(TypeError, match="callsign"):
            source.history(callsign=callsign)
    else:
        assert len(source.history(callsign=callsign)) == 2


@pytest.mark.parametrize("source", [SOURCES[0]], indirect=True)
def test_adsc_whitespace_is_not_normalized(source: Source) -> None:
    with source.client.database.begin() as connection:
        connection.execute(
            source.model.__table__.update()
            .where(source.model.time == START)
            .values(callsign="FIRST  ")
        )
    result = source.history(callsign="FIRST%")
    assert result.callsign.tolist() == ["FIRST  ", "FIRST"]
    assert len(source.history(callsign="FIRST")) == 1


@pytest.mark.parametrize("source", [SOURCES[2]], indirect=True)
def test_df18_source_filters(source: Source) -> None:
    assert len(source.history(control_field=0)) == 1
    assert len(source.history(control_field=iter([0, 6]))) == 2
    assert source.history(control_field=[]) is None
    assert len(source.history(message_kind="pos%")) == 1
    assert len(source.history(message_kind=["identification", "velocity"])) == 2
    assert not hasattr(source.client, "df18_messages")
    with pytest.raises(TypeError, match="icao24"):
        source.history(icao24="abc001")

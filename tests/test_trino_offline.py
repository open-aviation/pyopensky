"""Execute generated queries on synthetic data without OpenSky or its cache."""

import re
from pathlib import Path
from typing import Any, Iterable, Iterator
from unittest.mock import patch

import pytest
from sqlalchemy import (
    Column,
    CursorResult,
    Float,
    Integer,
    MetaData,
    Select,
    String,
    Table,
    TextClause,
    create_engine,
    event,
    false,
    func,
    insert,
    literal,
    or_,
    select,
    tuple_,
)
from sqlalchemy.orm import aliased
from sqlalchemy.sql import ColumnElement
from trino.sqlalchemy.dialect import TrinoDialect

import pandas as pd
import pyopensky.trino as trino_module
from pyopensky.schema import (
    AcasData4,
    AllcallRepliesData4,
    FlightsData4,
    FlightsData5,
    IdentificationData4,
    OperationalStatusData4,
    PositionData4,
    RollcallRepliesData4,
    StateVectorsData4,
    UTCTimestampFloat,
    UTCTimestampInteger,
    VelocityData4,
)
from pyopensky.time import to_datetime
from pyopensky.trino import Trino

START = "2025-01-01"
STOP = "2025-01-02"
ROUTES = [("KJFK", "EGLL"), ("KMIA", "LFPG")]
COLUMNS = ("time", "icao24", "callsign")
RAW_TABLES = (
    RollcallRepliesData4,
    PositionData4,
    VelocityData4,
    AcasData4,
    AllcallRepliesData4,
    IdentificationData4,
    OperationalStatusData4,
)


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


@pytest.fixture
def offline(monkeypatch: pytest.MonkeyPatch) -> Iterator[OfflineTrino]:
    def no_network(*args: Any, **kwargs: Any) -> None:
        pytest.fail("Offline tests must not connect to OpenSky")

    monkeypatch.setattr(Trino, "connect", no_network)
    client = OfflineTrino()
    metadata = MetaData()
    tables = {}
    for schema in (FlightsData4, FlightsData5, StateVectorsData4, *RAW_TABLES):
        # SQLite does not support the ARRAY types in the production schema.
        tables[schema] = Table(
            schema.__tablename__,
            metadata,
            *(
                Column(
                    column.name,
                    Integer
                    if isinstance(column.type, (Integer, UTCTimestampInteger))
                    else Float
                    if isinstance(column.type, (Float, UTCTimestampFloat))
                    else String,
                )
                for column in schema.__table__.columns
            ),
        )
    metadata.create_all(client.database)
    epoch = int(to_datetime(START).timestamp())
    flights = [
        dict(
            icao24=f"a0000{index}",
            callsign=f"TEST{index}".ljust(8),
            estdepartureairport=departure,
            estarrivalairport=arrival,
            firstseen=epoch + 3600,
            lastseen=epoch + 10800,
            day=epoch,
            estarrivalairporthorizdistance=index * 100,
        )
        for index, (departure, arrival) in enumerate(
            [*ROUTES, ("KJFK", "LFPG"), ("KMIA", "EGLL"), ("EGLL", "KJFK")]
        )
    ]
    # Two samples per flight, plus one outside each flight's time interval.
    vectors = [
        dict(
            icao24=flight["icao24"],
            callsign=flight["callsign"],
            time=epoch + offset,
            hour=epoch + offset // 3600 * 3600,
            baroaltitude="1000",
            lat="50",
            lon="0",
        )
        for flight in flights
        for offset in (7200, 7210, 14400)
    ]
    messages: list[dict[str, Any]] = [
        dict(
            icao24=flight["icao24"],
            mintime=epoch + offset,
            hour=epoch + offset // 3600 * 3600,
            rawmsg="1234567890abcd",
            msgcount=2,
        )
        for flight in flights
        for offset in (7200, 7210, 14400)
    ]
    messages.append({**messages[0], "rawmsg": None})
    with client.database.begin() as connection:
        connection.execute(tables[FlightsData4].insert(), flights)
        connection.execute(tables[FlightsData5].insert(), flights)
        connection.execute(tables[StateVectorsData4].insert(), vectors)
        for raw_table in RAW_TABLES:
            connection.execute(tables[raw_table].insert(), messages)
    yield client
    client.database.dispose()


def assert_one_join(client: OfflineTrino) -> None:
    statement = client.statements[-1]
    assert len(statement.get_final_froms()) == 1
    sql = str(statement.compile(dialect=TrinoDialect()))
    assert sql.count("FROM flights_data4") == 1
    assert "flights_data4.day >=" in sql
    assert "state_vectors_data4.hour <" in sql


def test_history_exact_routes(offline: OfflineTrino) -> None:
    result = offline.history(
        START, STOP, routes=ROUTES, selected_columns=COLUMNS, cached=False
    )
    assert result is not None
    assert len(result) == 4
    assert set(result.icao24) == {"a00000", "a00001"}
    assert offline.options == [(False, False)]
    assert_one_join(offline)
    sql = str(
        offline.statements[-1].compile(
            dialect=TrinoDialect(), compile_kwargs={"literal_binds": True}
        )
    )
    assert "IN (('KJFK', 'EGLL'), ('KMIA', 'LFPG'))" in sql


def test_history_routes_match_individual_queries(offline: OfflineTrino) -> None:
    separate = [
        offline.history(
            START,
            STOP,
            departure_airport=departure,
            arrival_airport=arrival,
            selected_columns=COLUMNS,
        )
        for departure, arrival in ROUTES
    ]
    batched = offline.history(
        START, STOP, routes=ROUTES, selected_columns=COLUMNS
    )
    assert batched is not None
    expected = pd.concat([df for df in separate if df is not None])
    pd.testing.assert_frame_equal(
        batched.sort_values(list(COLUMNS)).reset_index(drop=True),
        expected.sort_values(list(COLUMNS)).reset_index(drop=True),
    )


@pytest.mark.parametrize("routes", [[], [("XXXX", "YYYY")]])
def test_no_matching_routes(
    offline: OfflineTrino, routes: list[tuple[str, str]]
) -> None:
    assert offline.history(START, STOP, routes=routes) is None
    assert offline.flightlist(START, STOP, routes=routes) is None


def test_duplicate_routes_do_not_duplicate_rows(offline: OfflineTrino) -> None:
    result = offline.history(START, STOP, routes=[ROUTES[0], ROUTES[0]])
    assert result is not None
    assert len(result) == 2


def test_routes_are_exact_not_wildcards(offline: OfflineTrino) -> None:
    assert offline.history(START, STOP, routes=[("K%", "EGLL")]) is None


def test_airport_lists_select_all_combinations(offline: OfflineTrino) -> None:
    result = offline.history(
        START,
        STOP,
        departure_airport=["KJFK", "KMIA"],
        arrival_airport=["EGLL", "LFPG"],
    )
    assert result is not None
    assert set(result.icao24) == {"a00000", "a00001", "a00002", "a00003"}


def test_routes_intersect_other_filters(offline: OfflineTrino) -> None:
    result = offline.history(
        START,
        STOP,
        StateVectorsData4.time < "2025-01-01 02:00:05",
        routes=ROUTES,
        airport=["KJFK"],
        icao24="A00000",
        callsign="TEST0",
        bounds=(-1, 49, 1, 51),
        selected_columns=COLUMNS,
        limit=1,
    )
    assert result is not None
    assert list(result.icao24) == ["a00000"]
    assert_one_join(offline)


@pytest.mark.parametrize("airport", [None, "KJFK"])
def test_flight_conditions_use_existing_alias(
    offline: OfflineTrino, airport: str | None
) -> None:
    result = offline.history(
        START,
        STOP,
        tuple_(
            FlightsData4.estdepartureairport, FlightsData4.estarrivalairport
        ).in_([ROUTES[0]]),
        airport=airport,
        selected_columns=COLUMNS,
    )
    assert result is not None
    assert list(result.icao24) == ["a00000", "a00000"]
    assert_one_join(offline)


def test_unprojected_flight_columns_and_nested_conditions(
    offline: OfflineTrino,
) -> None:
    result = offline.history(
        START,
        STOP,
        or_(
            func.coalesce(FlightsData4.estarrivalairporthorizdistance, 0)
            == 100,
            (FlightsData4.day == START)
            & (StateVectorsData4.icao24 == "a00000"),
        ),
        routes=ROUTES,
        selected_columns=COLUMNS,
    )
    assert result is not None
    assert set(result.icao24) == {"a00000", "a00001"}
    assert len(result) == 4
    assert_one_join(offline)


@pytest.mark.parametrize("routes", [None, ROUTES])
def test_flight_schema_attributes_in_selected_columns(
    offline: OfflineTrino, routes: list[tuple[str, str]] | None
) -> None:
    result = offline.history(
        START,
        STOP,
        routes=routes,
        selected_columns=(
            StateVectorsData4.icao24,
            FlightsData4.estdepartureairport,
            FlightsData4.day,
            "FlightsData4.estarrivalairporthorizdistance",
        ),
    )
    assert result is not None
    assert len(result) == (10 if routes is None else 4)
    expected = {"KJFK", "KMIA", "EGLL"} if routes is None else {"KJFK", "KMIA"}
    assert set(result.estdepartureairport) == expected
    assert set(result.estarrivalairporthorizdistance) == (
        {0, 100, 200, 300, 400} if routes is None else {0, 100}
    )
    assert_one_join(offline)


@pytest.mark.parametrize("column", ["firstseen", "FlightsData4.firstseen"])
def test_selecting_flight_names_enables_join(
    offline: OfflineTrino, column: str
) -> None:
    result = offline.history(START, STOP, selected_columns=("icao24", column))
    assert result is not None
    assert len(result) == 10
    assert "firstseen" in result.columns
    assert_one_join(offline)


def test_plain_history_does_not_join_flights(offline: OfflineTrino) -> None:
    result = offline.history(START, STOP, selected_columns=COLUMNS)
    assert result is not None
    assert len(result) == 15
    assert "flights_data4" not in str(offline.statements[-1])


@pytest.mark.parametrize("routes", [None, ROUTES])
def test_history_labeled_state_columns(
    offline: OfflineTrino, routes: list[tuple[str, str]] | None
) -> None:
    result = offline.history(
        START,
        STOP,
        routes=routes,
        selected_columns=(
            StateVectorsData4.time.label("observation_time"),
            StateVectorsData4.icao24,
        ),
    )
    assert result is not None
    assert list(result.columns) == ["observation_time", "icao24"]
    assert len(result) == (15 if routes is None else 4)
    assert result.observation_time.notna().all()
    if routes is None:
        assert "flights_data4" not in str(offline.statements[-1])
    else:
        assert_one_join(offline)


@pytest.mark.parametrize("routes", [None, ROUTES])
@pytest.mark.parametrize("labeled", [False, True])
def test_history_state_aggregate(
    offline: OfflineTrino, routes: list[tuple[str, str]] | None, labeled: bool
) -> None:
    expression = func.count(StateVectorsData4.time)
    result = offline.history(
        START,
        STOP,
        routes=routes,
        selected_columns=(
            expression.label("samples") if labeled else expression,
        ),
    )
    assert result is not None
    assert result.iloc[:, 0].tolist() == [15 if routes is None else 4]
    if routes is None:
        assert "flights_data4" not in str(offline.statements[-1])
    else:
        assert_one_join(offline)


@pytest.mark.parametrize("routes", [None, ROUTES])
def test_history_labeled_flight_and_mixed_expressions(
    offline: OfflineTrino, routes: list[tuple[str, str]] | None
) -> None:
    result = offline.history(
        START,
        STOP,
        routes=routes,
        selected_columns=(
            FlightsData4.estdepartureairport.label("departure"),
            func.coalesce(
                FlightsData4.estarrivalairporthorizdistance, -1
            ).label("distance"),
            func.coalesce(FlightsData4.icao24, StateVectorsData4.icao24).label(
                "identifier"
            ),
        ),
    )
    assert result is not None
    assert len(result) == (10 if routes is None else 4)
    assert set(result.distance) == (
        {0, 100, 200, 300, 400} if routes is None else {0, 100}
    )
    assert set(result.identifier) == (
        {f"a0000{i}" for i in range(5)}
        if routes is None
        else {"a00000", "a00001"}
    )
    assert_one_join(offline)


@pytest.mark.parametrize("routes", [None, ROUTES])
def test_history_flight_aggregate_enables_join(
    offline: OfflineTrino, routes: list[tuple[str, str]] | None
) -> None:
    result = offline.history(
        START,
        STOP,
        routes=routes,
        selected_columns=(func.count(FlightsData4.firstseen).label("samples"),),
    )
    assert result is not None
    assert result.samples.tolist() == [10 if routes is None else 4]
    assert_one_join(offline)


def test_history_independent_projection_does_not_enable_join(
    offline: OfflineTrino,
) -> None:
    flights = (
        select(func.count(FlightsData4.icao24))
        .where(FlightsData4.day == START)
        .scalar_subquery()
    )
    result = offline.history(
        START,
        STOP,
        selected_columns=(StateVectorsData4.icao24, flights.label("flights")),
    )
    assert result is not None
    assert len(result) == 15
    assert result.flights.eq(5).all()
    statement = offline.statements[-1]
    assert len(statement.get_final_froms()) == 1
    assert "JOIN" not in str(statement)


def test_routes_keep_requested_time_window(offline: OfflineTrino) -> None:
    result = offline.history(
        "2025-01-01 02:00:05",
        "2025-01-01 02:00:15",
        routes=ROUTES,
        time_buffer="12h",
        selected_columns=COLUMNS,
    )
    assert result is not None
    assert len(result) == 2
    assert all(result.time == pd.Timestamp("2025-01-01 02:00:10", tz="UTC"))


@pytest.mark.parametrize("table", [FlightsData4, FlightsData5])
def test_flightlist_routes(
    offline: OfflineTrino, table: type[FlightsData4] | type[FlightsData5]
) -> None:
    result = offline.flightlist(START, STOP, routes=ROUTES, Table=table)
    assert result is not None
    assert set(zip(result.departure, result.arrival)) == set(ROUTES)
    assert len(result) == 2
    filtered = offline.flightlist(
        START, STOP, routes=ROUTES, departure_airport="KJFK", Table=table
    )
    assert filtered is not None
    assert list(filtered.icao24) == ["a00000"]


@pytest.mark.parametrize("method", ["history", "flightlist"])
def test_existing_airport_conflicts(offline: OfflineTrino, method: str) -> None:
    with pytest.raises(RuntimeError, match="airport may not be set"):
        getattr(offline, method)(
            START, STOP, routes=ROUTES, airport="KJFK", arrival_airport="EGLL"
        )


@pytest.mark.parametrize("table", RAW_TABLES)
def test_rawdata_exact_routes(offline: OfflineTrino, table: Any) -> None:
    result = offline.rawdata(
        START, STOP, routes=ROUTES, Table=table, cached=False
    )
    assert result is not None
    assert len(result) == 4
    assert set(result.icao24) == {"a00000", "a00001"}
    assert result.rawmsg.notna().all()
    assert offline.options == [(False, False)]
    statement = offline.statements[-1]
    assert len(statement.get_final_froms()) == 1
    sql = str(statement.compile(dialect=TrinoDialect()))
    assert sql.count("FROM flights_data4") == 1
    assert "flights_data4.day >=" in sql
    assert f"{table.__tablename__}.hour <" in sql


def test_rawdata_routes_match_individual_queries(offline: OfflineTrino) -> None:
    separate = [
        offline.rawdata(
            START, STOP, departure_airport=departure, arrival_airport=arrival
        )
        for departure, arrival in ROUTES
    ]
    batched = offline.rawdata(START, STOP, routes=ROUTES)
    assert batched is not None
    expected = pd.concat([df for df in separate if df is not None])
    keys = ["icao24", "mintime"]
    pd.testing.assert_frame_equal(
        batched.sort_values(keys).reset_index(drop=True),
        expected.sort_values(keys).reset_index(drop=True),
    )


@pytest.mark.parametrize("routes", [[], [("XXXX", "YYYY")], [("K%", "EGLL")]])
def test_rawdata_no_matching_routes(
    offline: OfflineTrino, routes: list[tuple[str, str]]
) -> None:
    assert offline.rawdata(START, STOP, routes=routes) is None


def test_rawdata_duplicate_routes(offline: OfflineTrino) -> None:
    result = offline.rawdata(START, STOP, routes=[ROUTES[0], ROUTES[0]])
    assert result is not None
    assert len(result) == 2


def test_rawdata_routes_intersect_filters(offline: OfflineTrino) -> None:
    result = offline.rawdata(
        START,
        STOP,
        RollcallRepliesData4.mintime < "2025-01-01 02:00:05",
        routes=ROUTES,
        departure_airport=["KJFK"],
        icao24="A00000",
        limit=1,
    )
    assert result is not None
    assert list(result.icao24) == ["a00000"]


@pytest.mark.parametrize("airport", [None, "KJFK"])
def test_rawdata_flight_conditions_use_alias(
    offline: OfflineTrino, airport: str | None
) -> None:
    result = offline.rawdata(
        START,
        STOP,
        or_(
            func.coalesce(FlightsData4.estarrivalairporthorizdistance, 0)
            == 100,
            (FlightsData4.day == START)
            & (RollcallRepliesData4.icao24 == "a00000"),
        ),
        airport=airport,
    )
    assert result is not None
    expected = {"a00000", "a00001"} if airport is None else {"a00000"}
    assert set(result.icao24) == expected
    assert len(result) == 2 * len(expected)
    assert len(offline.statements[-1].get_final_froms()) == 1


@pytest.mark.parametrize("routes", [None, ROUTES])
def test_rawdata_flight_extra_columns(
    offline: OfflineTrino, routes: list[tuple[str, str]] | None
) -> None:
    result = offline.rawdata(
        START,
        STOP,
        routes=routes,
        extra_columns=(
            FlightsData4.estdepartureairport,
            FlightsData4.day,
            RollcallRepliesData4.msgcount,
        ),
    )
    assert result is not None
    assert len(result) == (10 if routes is None else 4)
    assert result.columns.is_unique
    assert result.msgcount.eq(2).all()
    assert "estdepartureairport" in result.columns
    assert "day" in result.columns
    assert len(offline.statements[-1].get_final_froms()) == 1


def test_rawdata_plain_query_does_not_join_flights(
    offline: OfflineTrino,
) -> None:
    result = offline.rawdata(
        START, STOP, extra_columns=(RollcallRepliesData4.msgcount,)
    )
    assert result is not None
    assert len(result) == 15
    assert list(result.columns) == ["mintime", "rawmsg", "icao24", "msgcount"]
    assert "flights_data4" not in str(offline.statements[-1])


@pytest.mark.parametrize(
    "selection", [{"callsign": "TEST0"}, {"bounds": (-1, 49, 1, 51)}]
)
def test_rawdata_existing_state_vector_selection(
    offline: OfflineTrino, selection: dict[str, Any]
) -> None:
    result = offline.rawdata(START, STOP, **selection)
    assert result is not None
    assert len(result) == (3 if "callsign" in selection else 15)
    sql = str(offline.statements[-1])
    assert "state_vectors_data4" in sql
    assert "flights_data4" not in sql


@pytest.mark.parametrize(
    "selection", [{"callsign": "TEST0"}, {"bounds": (-1, 49, 1, 51)}]
)
def test_rawdata_routes_keep_selection_restrictions(
    offline: OfflineTrino, selection: dict[str, Any]
) -> None:
    with pytest.raises(RuntimeError, match="Filter on only one among"):
        offline.rawdata(START, STOP, routes=ROUTES, **selection)
    assert not offline.statements


def test_session_properties_are_copied_and_forwarded(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    properties = {"join_distribution_type": "BROADCAST"}
    client = Trino(session_properties=properties)
    properties["join_distribution_type"] = "PARTITIONED"
    monkeypatch.setattr(client, "token", lambda: None)
    with patch.object(trino_module, "create_engine") as factory:
        client.engine()
        forwarded = factory.call_args.kwargs["connect_args"][
            "session_properties"
        ]
        assert forwarded == {"join_distribution_type": "BROADCAST"}
        forwarded["join_distribution_type"] = "AUTOMATIC"
        client.engine()
        assert factory.call_args.kwargs["connect_args"][
            "session_properties"
        ] == {"join_distribution_type": "BROADCAST"}


def test_default_session_properties_are_independent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    first, second = Trino(), Trino()
    assert first.session_properties == second.session_properties == {}
    monkeypatch.setattr(second, "token", lambda: None)
    with patch.object(trino_module, "create_engine") as factory:
        second.engine()
        assert (
            factory.call_args.kwargs["connect_args"]["session_properties"] == {}
        )
    first.session_properties["join_distribution_type"] = "BROADCAST"
    assert second.session_properties == {}


def test_session_properties_separate_cached_results(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(trino_module, "cache_path", tmp_path)

    def process_result(
        self: Trino, result: CursorResult[Any], batch_size: int = 50_000
    ) -> Iterable[pd.DataFrame]:
        yield pd.DataFrame(result.fetchall(), columns=list(result.keys()))

    monkeypatch.setattr(Trino, "process_result", process_result)
    configurations = [
        {},
        {"join_distribution_type": "BROADCAST"},
        {"join_distribution_type": "BROADCAST", "query_max_run_time": "1m"},
        {"query_max_run_time": "1m", "join_distribution_type": "BROADCAST"},
    ]
    connections = []
    for configuration in configurations:
        client = Trino(session_properties=configuration)
        engine = create_engine("sqlite://")

        @event.listens_for(engine, "connect")
        def register(connection: Any, record: Any) -> None:
            connections.append(connection)
            connection.create_function(
                "session_property",
                1,
                lambda key: client.session_properties.get(key, "AUTOMATIC"),
            )

        monkeypatch.setattr(client, "connect", engine.connect)
        try:
            result = client.query(
                "SELECT session_property('join_distribution_type') AS value"
            )
            assert result.value.iloc[0] == configuration.get(
                "join_distribution_type", "AUTOMATIC"
            )
        finally:
            engine.dispose()
    # Reordered properties reuse the third query's result, without connecting.
    assert len(connections) == 3
    assert len(list(tmp_path.glob("*.parquet"))) == 3


@pytest.mark.parametrize("method", ["history", "rawdata"])
@pytest.mark.parametrize("routes", [None, [ROUTES[0]]])
@pytest.mark.parametrize("outer_flight_filter", [False, True])
def test_independent_flight_subquery_is_preserved(
    offline: OfflineTrino,
    method: str,
    routes: list[tuple[str, str]] | None,
    outer_flight_filter: bool,
) -> None:
    # Select an aircraft by a previous flight outside the outer time window.
    with offline.database.begin() as connection:
        connection.execute(
            insert(FlightsData4).values(
                icao24="a00000",
                callsign="PAST",
                firstseen="2024-01-01 01:00",
                lastseen="2024-01-01 03:00",
                day="2024-01-01",
                estdepartureairport="LFPG",
                estarrivalairport="EGLL",
            )
        )
    table = StateVectorsData4 if method == "history" else RollcallRepliesData4
    condition = table.icao24.in_(
        select(FlightsData4.icao24).where(
            FlightsData4.day == "2024-01-01",
            FlightsData4.estdepartureairport == "LFPG",
        )
    )
    if outer_flight_filter:
        condition &= FlightsData4.day == START
    result = getattr(offline, method)(START, STOP, condition, routes=routes)
    assert result is not None
    assert set(result.icao24) == {"a00000"}
    # Without an explicit flight selection, keep all three samples/messages.
    has_join = routes is not None or outer_flight_filter
    assert len(result) == (2 if has_join else 3)
    statement = offline.statements[-1]
    assert len(statement.get_final_froms()) == 1
    sql = str(statement.compile(dialect=TrinoDialect()))
    assert sql.count("FROM flights_data4") == (2 if has_join else 1)


def flight_sample_count(mode: str) -> ColumnElement[int]:
    samples = (
        StateVectorsData4 if mode == "unaliased" else aliased(StateVectorsData4)
    )
    statement = select(func.count(samples.time)).where(
        samples.icao24 == FlightsData4.icao24
    )
    if mode in ("explicit", "unaliased"):
        statement = statement.correlate(FlightsData4)
    elif mode == "except":
        statement = statement.correlate_except(samples)
    elif mode in (
        "disabled",
        "keep_flights",
        "correlate_samples",
        "auto_local",
    ):
        statement = statement.where(FlightsData4.day == START)
        if mode == "disabled":
            statement = statement.correlate(None)
        elif mode == "keep_flights":
            statement = statement.correlate_except(FlightsData4)
        elif mode == "correlate_samples":
            statement = statement.correlate(samples)
    return statement.scalar_subquery()


@pytest.mark.parametrize("method", ["history", "rawdata"])
@pytest.mark.parametrize("routes", [None, ROUTES])
@pytest.mark.parametrize("mode", ["explicit", "unaliased", "auto", "except"])
def test_correlated_flight_condition(
    offline: OfflineTrino,
    method: str,
    routes: list[tuple[str, str]] | None,
    mode: str,
) -> None:
    conditions = [flight_sample_count(mode) == 3]
    if mode == "auto":
        # Implicit correlation follows an existing outer flight reference;
        # only explicit correlation requests a join on its own.
        conditions.append(FlightsData4.day == START)
    result = getattr(offline, method)(START, STOP, *conditions, routes=routes)
    assert result is not None
    assert len(result) == (10 if routes is None else 4)
    if method == "history":
        assert_one_join(offline)
    else:
        assert_raw_one_join(offline)


def assert_raw_one_join(offline: OfflineTrino) -> None:
    statement = offline.statements[-1]
    assert len(statement.get_final_froms()) == 1
    sql = str(statement.compile(dialect=TrinoDialect()))
    assert sql.count("FROM flights_data4") == 1
    assert "flights_data4.day >=" in sql
    assert "rollcall_replies_data4.hour <" in sql


@pytest.mark.parametrize("method", ["history", "rawdata"])
@pytest.mark.parametrize("routes", [None, ROUTES])
@pytest.mark.parametrize(
    "mode", ["disabled", "keep_flights", "correlate_samples"]
)
def test_local_flight_binding_is_not_adapted(
    offline: OfflineTrino,
    method: str,
    routes: list[tuple[str, str]] | None,
    mode: str,
) -> None:
    result = getattr(offline, method)(
        START, STOP, flight_sample_count(mode) == 15, routes=routes
    )
    assert result is not None
    assert len(result) == (15 if routes is None else 4)
    sql = str(offline.statements[-1].compile(dialect=TrinoDialect()))
    # The inner FROM lists samples first, then flights after a comma.
    tables = re.findall(r"(?:FROM|JOIN|,)\s+flights_data4(?=\s|\)|,|$)", sql)
    assert len(tables) == (1 if routes is None else 2)


@pytest.mark.parametrize("method", ["history", "rawdata"])
@pytest.mark.parametrize("routes", [None, ROUTES])
@pytest.mark.parametrize("mode", ["explicit", "except"])
def test_multilevel_explicit_flight_correlation(
    offline: OfflineTrino,
    method: str,
    routes: list[tuple[str, str]] | None,
    mode: str,
) -> None:
    count = select(flight_sample_count(mode)).scalar_subquery()
    result = getattr(offline, method)(START, STOP, count == 3, routes=routes)
    assert result is not None
    assert len(result) == (10 if routes is None else 4)
    sql = str(offline.statements[-1].compile(dialect=TrinoDialect()))
    assert sql.count("FROM flights_data4") == 1


def add_past_flight(offline: OfflineTrino) -> None:
    with offline.database.begin() as connection:
        connection.execute(
            insert(FlightsData4).values(
                icao24="ffffff",
                callsign="PAST",
                firstseen="2024-01-01 01:00",
                lastseen="2024-01-01 03:00",
                day="2024-01-01",
            )
        )


@pytest.mark.parametrize("method", ["history", "rawdata"])
@pytest.mark.parametrize("routes", [None, ROUTES])
@pytest.mark.parametrize("aliased_parent", [False, True])
def test_parent_flight_binding_scope(
    offline: OfflineTrino,
    method: str,
    routes: list[tuple[str, str]] | None,
    aliased_parent: bool,
) -> None:
    add_past_flight(offline)
    # A local physical flight table shadows the root binding. A differently
    # aliased flight table does not: explicit correlation crosses that scope.
    past = aliased(FlightsData4) if aliased_parent else FlightsData4
    parent = (
        select(func.count(past.icao24))
        .where(
            past.day == "2024-01-01",
            flight_sample_count("explicit") == (3 if aliased_parent else 0),
        )
        .scalar_subquery()
    )
    result = getattr(offline, method)(START, STOP, parent == 1, routes=routes)
    assert result is not None
    has_join = routes is not None or aliased_parent
    assert len(result) == (4 if routes else 10 if has_join else 15)
    sql = str(offline.statements[-1].compile(dialect=TrinoDialect()))
    assert sql.count("FROM flights_data4") == (2 if has_join else 1)


@pytest.mark.parametrize("routes", [None, ROUTES])
@pytest.mark.parametrize("mode", ["explicit", "auto", "except"])
def test_correlated_flight_projection(
    offline: OfflineTrino,
    routes: list[tuple[str, str]] | None,
    mode: str,
) -> None:
    conditions = (FlightsData4.day == START,) if mode == "auto" else ()
    result = offline.history(
        START,
        STOP,
        *conditions,
        routes=routes,
        selected_columns=(
            StateVectorsData4.icao24,
            flight_sample_count(mode).label("samples"),
        ),
    )
    assert result is not None
    assert len(result) == (10 if routes is None else 4)
    assert result.samples.eq(3).all()
    assert_one_join(offline)


@pytest.mark.parametrize("routes", [None, ROUTES])
def test_independent_flight_projection_with_join(
    offline: OfflineTrino,
    routes: list[tuple[str, str]] | None,
) -> None:
    add_past_flight(offline)
    past = (
        select(func.count(FlightsData4.icao24))
        .where(FlightsData4.day == "2024-01-01")
        .scalar_subquery()
    )
    result = offline.history(
        START,
        STOP,
        routes=routes,
        selected_columns=(StateVectorsData4.icao24, past.label("past")),
    )
    assert result is not None
    assert len(result) == (15 if routes is None else 4)
    assert result.past.eq(1).all()


@pytest.mark.parametrize("method", ["history", "rawdata"])
@pytest.mark.parametrize("routes", [None, ROUTES])
@pytest.mark.parametrize("direct", [False, True])
def test_correlated_flight_exists(
    offline: OfflineTrino,
    method: str,
    routes: list[tuple[str, str]] | None,
    direct: bool,
) -> None:
    if direct:
        statement = select(FlightsData4.icao24).where(
            FlightsData4.estdepartureairport == "KJFK"
        )
    else:
        samples = aliased(StateVectorsData4)
        statement = select(samples.icao24).where(
            samples.icao24 == FlightsData4.icao24,
            samples.time > FlightsData4.lastseen,
            FlightsData4.estdepartureairport == "KJFK",
        )
    condition = statement.correlate(FlightsData4).exists()
    result = getattr(offline, method)(START, STOP, condition, routes=routes)
    assert result is not None
    assert set(result.icao24) == (
        {"a00000", "a00002"} if routes is None else {"a00000"}
    )
    sql = str(offline.statements[-1].compile(dialect=TrinoDialect()))
    assert sql.count("FROM flights_data4") == 1


@pytest.mark.parametrize("method", ["history", "rawdata"])
@pytest.mark.parametrize("routes", [None, ROUTES])
@pytest.mark.parametrize("mode", ["explicit", "auto", "except"])
def test_correlated_union_branches(
    offline: OfflineTrino,
    method: str,
    routes: list[tuple[str, str]] | None,
    mode: str,
) -> None:
    samples = aliased(StateVectorsData4)
    branch = select(samples.icao24).where(
        samples.icao24 == FlightsData4.icao24,
        FlightsData4.estdepartureairport == "KJFK",
    )
    if mode == "explicit":
        branch = branch.correlate(FlightsData4)
    elif mode == "except":
        branch = branch.correlate_except(samples)
    condition = branch.union_all(
        select(literal("none")).where(false())
    ).exists()
    outer = (FlightsData4.day == START,) if mode == "auto" else ()
    result = getattr(offline, method)(
        START, STOP, condition, *outer, routes=routes
    )
    assert result is not None
    assert set(result.icao24) == (
        {"a00000", "a00002"} if routes is None else {"a00000"}
    )
    sql = str(offline.statements[-1].compile(dialect=TrinoDialect()))
    assert sql.count("FROM flights_data4") == 1


@pytest.mark.parametrize("method", ["history", "rawdata"])
@pytest.mark.parametrize("routes", [None, ROUTES])
def test_local_flight_join_is_not_partially_correlated(
    offline: OfflineTrino,
    method: str,
    routes: list[tuple[str, str]] | None,
) -> None:
    # correlate(FlightsData4) cannot remove one side of an explicit JOIN.
    local = (
        select(func.count(StateVectorsData4.time))
        .select_from(StateVectorsData4)
        .join(FlightsData4, StateVectorsData4.icao24 == FlightsData4.icao24)
        .where(FlightsData4.day == START)
        .correlate(FlightsData4)
        .scalar_subquery()
    )
    result = getattr(offline, method)(START, STOP, local == 15, routes=routes)
    assert result is not None
    assert len(result) == (15 if routes is None else 4)
    sql = str(offline.statements[-1].compile(dialect=TrinoDialect()))
    tables = re.findall(r"(?:FROM|JOIN|,)\s+flights_data4(?=\s|\)|,|$)", sql)
    assert len(tables) == (1 if routes is None else 2)


@pytest.mark.parametrize("method", ["history", "rawdata"])
@pytest.mark.parametrize("routes", [None, ROUTES])
def test_implicit_correlation_does_not_cross_select_scopes(
    offline: OfflineTrino,
    method: str,
    routes: list[tuple[str, str]] | None,
) -> None:
    # The intermediate SELECT has no flight binding. Automatic correlation
    # must not reach across it to the root's bounded flight subquery.
    nested = select(flight_sample_count("auto_local")).scalar_subquery()
    result = getattr(offline, method)(START, STOP, nested == 15, routes=routes)
    assert result is not None
    assert len(result) == (15 if routes is None else 4)
    sql = str(offline.statements[-1].compile(dialect=TrinoDialect()))
    tables = re.findall(r"(?:FROM|JOIN|,)\s+flights_data4(?=\s|\)|,|$)", sql)
    assert len(tables) == (1 if routes is None else 2)

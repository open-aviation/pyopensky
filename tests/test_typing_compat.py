"""Runtime contracts behind the upgraded pandas/SQLAlchemy annotations."""

from typing import Any
from unittest.mock import Mock
from urllib.parse import parse_qs, urlparse

import pytest
from sqlalchemy import (
    BigInteger,
    Column,
    Double,
    Integer,
    MetaData,
    Select,
    String,
    Table,
    TextClause,
    create_engine,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column
from trino.sqlalchemy.dialect import TrinoDialect

import pandas as pd
from pyopensky.rest import REST
from pyopensky.schema import (
    AcasData4,
    Address,
    AllcallRepliesData4,
    Base,
    IdentificationData4,
    OperationalStatusData4,
    PositionData4,
    RawTable,
    RollcallRepliesData4,
    Sensors,
    UTCTimestampBigInteger,
    UTCTimestampFloat,
    UTCTimestampInteger,
    VelocityData4,
)
from pyopensky.time import split_times, to_datetime
from pyopensky.trino import Trino


class CustomBase(DeclarativeBase):
    type_annotation_map = Base.type_annotation_map.copy()


class CustomRaw(CustomBase):
    __tablename__ = "custom_raw"

    sensors: Mapped[Sensors]
    rawmsg: Mapped[str]
    mintime: Mapped[pd.Timestamp] = mapped_column(UTCTimestampFloat)
    maxtime: Mapped[pd.Timestamp] = mapped_column(UTCTimestampFloat)
    msgcount: Mapped[int] = mapped_column(BigInteger)
    icao24: Mapped[Address]
    hour: Mapped[pd.Timestamp] = mapped_column(primary_key=True)


# Statically checked: model classes, not record instances, satisfy RawTable.
MODELS: tuple[RawTable, ...] = (
    AcasData4,
    AllcallRepliesData4,
    IdentificationData4,
    OperationalStatusData4,
    PositionData4,
    RollcallRepliesData4,
    VelocityData4,
    CustomRaw,
)


@pytest.mark.parametrize("model", MODELS)
def test_raw_protocol_describes_model_class(model: RawTable) -> None:
    assert model.rawmsg.key == "rawmsg"
    assert model.mintime.key == "mintime"
    assert model.hour.key == "hour"
    assert "rawmsg" in model.__table__.c


def test_custom_raw_model_remains_queryable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    engine = create_engine("sqlite://").execution_options(compiled_cache=None)
    table = Table(
        "custom_raw",
        MetaData(),
        Column("sensors", String),
        Column("rawmsg", String),
        Column("mintime", Double),
        Column("maxtime", Double),
        Column("msgcount", BigInteger),
        Column("icao24", String),
        Column("hour", Integer),
    )
    table.metadata.create_all(engine)
    epoch = int(to_datetime("2026-11-01").timestamp())
    with engine.begin() as connection:
        connection.execute(
            table.insert(),
            {
                "rawmsg": "example",
                "mintime": epoch + 0.125,
                "maxtime": epoch + 0.5,
                "msgcount": 1,
                "icao24": "abcdef",
                "hour": epoch,
            },
        )
    client = Trino()

    def query(
        statement: str | TextClause | Select[*tuple[Any, ...]],
        cached: bool = True,
        compress: bool = False,
    ) -> pd.DataFrame:
        assert isinstance(statement, Select)
        with engine.connect() as connection:
            result = connection.execute(statement)
            return pd.DataFrame(result.fetchall(), columns=list(result.keys()))

    monkeypatch.setattr(client, "query", query)
    try:
        result = client.rawdata(
            "2026-11-01",
            "2026-11-02",
            Table=CustomRaw,
            icao24="ABCDEF",
            cached=False,
        )
        assert result is not None
        assert result.icao24.tolist() == ["abcdef"]
        assert result.mintime.tolist() == [epoch + 0.125]
    finally:
        engine.dispose()


@pytest.mark.parametrize("kind", [UTCTimestampInteger, UTCTimestampBigInteger])
@pytest.mark.parametrize("value", [None, pd.NaT, "2026-11-01T12:00:00Z"])
def test_timestamp_converter_missing_value_contract(
    kind: Any, value: Any
) -> None:
    converter = kind()
    dialect = TrinoDialect()
    bound = converter.process_bind_param(value, dialect)
    if value is None or value is pd.NaT:
        assert bound is None
        assert converter.process_result_value(bound, dialect) is pd.NaT
    else:
        assert bound == int(to_datetime(value).timestamp())
        assert converter.process_result_value(bound, dialect) == to_datetime(
            value
        )


def test_split_times_keeps_timedelta_frequency() -> None:
    before = to_datetime("2026-11-01 12:15Z")
    after = to_datetime("2026-11-01 13:15Z")
    periods = list(split_times(before, after))
    assert len(periods) == 2
    assert periods[0] == (
        before,
        after,
        to_datetime("2026-11-01 12:00Z"),
        to_datetime("2026-11-01 13:00Z"),
    )


@pytest.mark.parametrize("begin", [None, "2026-11-01 12:00Z"])
def test_aircraft_default_window_is_one_utc_day(
    begin: str | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    client = REST()
    payload = [
        {
            "firstSeen": 1,
            "lastSeen": 2,
            "icao24": "abcdef",
            "callsign": "TEST",
            "estDepartureAirport": "LFPG",
            "estArrivalAirport": "EHAM",
        }
    ]
    request = Mock(return_value=payload)
    monkeypatch.setattr(client, "get", request)
    try:
        assert len(client.aircraft("abcdef", begin=begin)) == 1
        params = parse_qs(urlparse(request.call_args.args[0]).query)
        start = int(params["begin"][0])
        assert int(params["end"][0]) - start == 86400
        if begin is None:
            assert start % 86400 == 0
        else:
            assert start == int(to_datetime(begin).timestamp())
    finally:
        client.client.close()


@pytest.mark.parametrize("day", [None, "2026-11-01 12:00Z"])
def test_sensor_date_uses_stored_utc_epoch(
    day: str | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    client = REST()
    request = Mock(return_value=[{"stats": {"123": {}}}])
    monkeypatch.setattr(client, "get", request)
    try:
        assert client.sensors(day) == {"123"}
        params = parse_qs(urlparse(request.call_args.args[0]).query)
        epoch = int(params["days"][0])
        if day is None:
            assert epoch % 86400 == 0
        else:
            assert epoch == int(to_datetime(day).timestamp())
    finally:
        client.client.close()

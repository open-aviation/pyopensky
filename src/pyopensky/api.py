from __future__ import annotations

from typing import Any, Callable, Iterable, Protocol, TypeVar

import pandas as pd

from .time import timelike

T = TypeVar("T")
ProgressbarType = Callable[[Iterable[T]], Iterable[T]]


class HasBounds(Protocol):
    @property
    def bounds(self) -> tuple[float, float, float, float]: ...


class OpenSkyDBAPI(Protocol):
    def flightlist(
        self,
        start: timelike,
        stop: timelike | None = None,
        *args: Any,  # more reasonable to be explicit about arguments
        departure_airport: str | list[str] | None = None,
        arrival_airport: str | list[str] | None = None,
        airport: str | list[str] | None = None,
        routes: list[tuple[str, str]] | None = None,
        callsign: str | list[str] | None = None,
        icao24: str | list[str] | None = None,
        cached: bool = True,
        compress: bool = False,
        limit: int | None = None,
        **kwargs: Any,
    ) -> pd.DataFrame | None: ...

    def history(
        self,
        start: timelike,
        stop: timelike | None = None,
        *args: Any,
        callsign: str | list[str] | None = None,
        icao24: str | list[str] | None = None,
        serials: int | Iterable[int] | None = None,
        bounds: (
            str | HasBounds | tuple[float, float, float, float] | None
        ) = None,
        departure_airport: str | list[str] | None = None,
        arrival_airport: str | list[str] | None = None,
        airport: str | list[str] | None = None,
        routes: list[tuple[str, str]] | None = None,
        time_buffer: str | pd.Timedelta | None = None,
        cached: bool = True,
        compress: bool = False,
        limit: int | None = None,
        **kwargs: Any,
    ) -> pd.DataFrame | None: ...

    def history_adsc(
        self,
        start: timelike,
        stop: timelike | None = None,
        *args: Any,
        callsign: str | list[str] | None = None,
        icao24: str | list[str] | None = None,
        bounds: (
            str | HasBounds | tuple[float, float, float, float] | None
        ) = None,
        cached: bool = True,
        compress: bool = False,
        limit: int | None = None,
        selected_columns: tuple[Any, ...] = (),
    ) -> pd.DataFrame | None: ...

    def history_mlat(
        self,
        start: timelike,
        stop: timelike | None = None,
        *args: Any,
        icao24: str | list[str] | None = None,
        bounds: (
            str | HasBounds | tuple[float, float, float, float] | None
        ) = None,
        cached: bool = True,
        compress: bool = False,
        limit: int | None = None,
        selected_columns: tuple[Any, ...] = (),
    ) -> pd.DataFrame | None: ...

    def history_df18(
        self,
        start: timelike,
        stop: timelike | None = None,
        *args: Any,
        callsign: str | list[str] | None = None,
        address: str | list[str] | None = None,
        control_field: int | Iterable[int] | None = None,
        message_kind: str | list[str] | None = None,
        bounds: (
            str | HasBounds | tuple[float, float, float, float] | None
        ) = None,
        cached: bool = True,
        compress: bool = False,
        limit: int | None = None,
        selected_columns: tuple[Any, ...] = (),
    ) -> pd.DataFrame | None: ...

    def rawdata(
        self,
        start: timelike,
        stop: timelike | None = None,
        *args: Any,  # more reasonable to be explicit about arguments
        icao24: str | list[str] | None = None,
        serials: int | Iterable[int] | None = None,
        bounds: HasBounds | tuple[float, float, float, float] | None = None,
        callsign: str | list[str] | None = None,
        departure_airport: str | list[str] | None = None,
        arrival_airport: str | list[str] | None = None,
        airport: str | list[str] | None = None,
        routes: list[tuple[str, str]] | None = None,
        cached: bool = True,
        compress: bool = False,
        limit: int | None = None,
        **kwargs: Any,
    ) -> pd.DataFrame | None: ...

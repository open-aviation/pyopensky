from __future__ import annotations

import contextlib
import functools
import hashlib
import logging
import signal
import sys
import threading
import time
from collections.abc import Generator
from datetime import timedelta
from multiprocessing.pool import ThreadPool
from operator import or_
from typing import (
    Any,
    Iterable,
    Literal,
    Mapping,
    Type,
    TypedDict,
    cast,
)

import httpcore
import httpx
import jwt
import stamina
from sqlalchemy import (
    Connection,
    CursorResult,
    Engine,
    Join,
    Select,
    TextClause,
    and_,
    create_engine,
    func,
    literal_column,
    select,
    tuple_,
)
from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm import aliased
from sqlalchemy.orm.attributes import InstrumentedAttribute
from sqlalchemy.sql import (
    ClauseElement,
    ColumnElement,
    ColumnExpressionArgument,
    SQLColumnExpression,
)
from sqlalchemy.sql.expression import text
from sqlalchemy.sql.selectable import SelectBase, Subquery
from sqlalchemy.sql.util import ClauseAdapter
from sqlalchemy.sql.visitors import replacement_traverse
from tqdm import tqdm
from trino.auth import JWTAuthentication, OAuth2Authentication
from trino.exceptions import HttpError, TrinoQueryError
from trino.sqlalchemy import URL

import pandas as pd

from .api import HasBounds, OpenSkyDBAPI
from .config import cache_path, trino_password, trino_username
from .schema import (
    Base,
    FlarmRaw,
    FlightsData4,
    FlightsData5,
    RawTable,
    ReadsbAdscStateVectors,
    ReadsbMlatStateVectors,
    RollcallRepliesData4,
    StateVectorsData4,
)
from .time import timelike, to_datetime

_log = logging.getLogger(__name__)

limit_resources_msg = """
*********************************************************************

You have hit the limit of your available queries.
(2 concurrent queries + 2 queued queries)

If you want to monitor your running queries, connect to
https://trino.opensky-network.org/ui/

- filter the queries based on your user id
- kill the irrelevant queries (click on the query id then press kill)
- try running your code again

*********************************************************************
"""


class Token(TypedDict):
    access_token: str
    preferred_username: str
    iat: int
    exp: int


def _contains_flight_table(from_clause: ClauseElement) -> bool:
    """Find a local flight binding without entering aliases or subqueries."""
    if from_clause.compare(FlightsData4.__table__):
        return True
    if isinstance(from_clause, Join):
        return _contains_flight_table(
            from_clause.left
        ) or _contains_flight_table(from_clause.right)
    return False


def _flight_correlation(statement: Select[*tuple[Any, ...]]) -> bool | None:
    """True/False for explicit correlation; None for automatic correlation."""
    # SQLAlchemy exposes correlate()/correlate_except(), but no public
    # correlation introspection API. Keep these reads isolated and tested.
    if FlightsData4.__table__ in statement._correlate:
        return True
    if statement._correlate_except is not None:
        return FlightsData4.__table__ not in statement._correlate_except
    return None if statement._auto_correlate else False


def _requires_flight_join(expression: SQLColumnExpression[Any]) -> bool:
    statement = select(expression)
    if FlightsData4.__table__ in statement.get_final_froms():
        return True

    def explicitly_correlated(element: ClauseElement) -> bool:
        if isinstance(element, Select):
            froms = element.get_final_froms()
            if (
                FlightsData4.__table__ in froms
                and _flight_correlation(element) is True
            ):
                return True
            if any(_contains_flight_table(table) for table in froms):
                # A local binding shadows the outer flight table, including
                # references correlated to this local table by deeper SELECTs.
                return False
        return any(
            explicitly_correlated(child) for child in element.get_children()
        )

    return any(explicitly_correlated(col) for col in statement.selected_columns)


def _adapt_flight_expression[T: ColumnElement[Any]](
    expression: T, flight_query: Subquery
) -> T:
    """Adapt outer flight references without rewriting local flight bindings."""
    adapter = ClauseAdapter(flight_query)

    def adapt[U: ColumnElement[Any] | SelectBase](
        root: U, immediate_outer: bool
    ) -> U:
        def replace(
            element: ClauseElement, **kwargs: Any
        ) -> ClauseElement | None:
            node = element
            if isinstance(node, SelectBase) and node is not root:
                if isinstance(node, Select):
                    froms = node.get_final_froms()
                    if FlightsData4.__table__ in froms:
                        correlation = _flight_correlation(node)
                        correlated = correlation is True or (
                            correlation is None
                            and immediate_outer
                            and len(froms) > 1
                        )
                        if not correlated:
                            return node
                    elif any(_contains_flight_table(table) for table in froms):
                        # A JOIN containing FlightsData4 remains a local FROM;
                        # correlation cannot remove just one side of that JOIN.
                        return node
                # Automatic correlation is immediate-only. Explicit correlation
                # may cross intervening SELECTs with no local flight binding.
                return adapt(
                    node,
                    immediate_outer if not isinstance(node, Select) else False,
                )
            return adapter.replace(node)

        # Traversal preserves expression roles, but SQLAlchemy's annotations
        # retain the input subtype only for ColumnElement, not Select.
        return cast(U, replacement_traverse(root, {}, replace))

    return adapt(expression, True)


@contextlib.contextmanager
def _terminate_as_exit() -> Generator[None, None, None]:
    """While a query runs, turn SIGTERM into SystemExit.

    By default, SIGTERM (``kill``) ends Python at once, without unwinding: the
    query would then keep running on the Trino server. As an exception, it
    lets the query be cancelled first. Only from the main thread, and only if
    no other handler is set; the default handler is restored afterwards.
    """
    if (
        threading.current_thread() is not threading.main_thread()
        or signal.getsignal(signal.SIGTERM) is not signal.SIG_DFL
    ):
        yield
        return

    def handler(signum: int, frame: Any) -> None:
        # further SIGTERMs (e.g. forwarded by `uv run`, or `pkill -f` hitting
        # both processes) must not interrupt the cancellation
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        raise SystemExit(128 + signum)

    signal.signal(signal.SIGTERM, handler)
    try:
        yield
    finally:
        signal.signal(signal.SIGTERM, signal.SIG_DFL)


class Trino(OpenSkyDBAPI):
    """Wrapper to OpenSky Trino database.

    Credentials are fetched from the configuration file. The default host is
    the production service; pass ``host="trino.dev.opensky-network.org"`` to
    access the development service. Other catalogs and schemas can also be
    selected. Authentication defaults to JWT with an OAuth fallback on the
    production host, and OAuth on other hosts. Use ``auth`` to override this.

    Result caches are isolated by host, catalog and schema.

    Before constructing queries, read ``.agents/skills/pyopensky/SKILL.md``:
    https://github.com/open-aviation/pyopensky/blob/master/.agents/skills/pyopensky/SKILL.md
    Prefer the provided functions: they already apply time/hour bounds (day
    for flights). Keep cached=True; almost never set it to False. Only custom
    scans need manually supplied time AND partition predicates, including
    independent inner scans. Use traffic for post-download processing.

    All methods return standard structures. When calls are made from the traffic
    library, they return advanced structures.

    :param session_properties: optional Trino session property names and values,
        applied to every connection opened by this client. For example,
        ``{"join_distribution_type": "BROADCAST"}``. By default, use the
        server's session settings.
    """

    _token: Token | None = None

    def __init__(
        self,
        host: str = "trino.opensky-network.org",
        catalog: str = "minio",
        schema: str = "osky",
        auth: Literal["auto", "jwt", "oauth"] = "auto",
        *,
        session_properties: Mapping[str, str] | None = None,
    ) -> None:
        self.host = host
        self.catalog = catalog
        self.schema = schema
        self.auth = auth
        self.session_properties = dict(session_properties or {})

    def token(self, **kwargs: Any) -> str | None:
        if trino_username is None or trino_password is None:
            _log.warning(
                "No credentials provided, "
                "falling back to browser authentication"
            )
            self._token = None
            return None

        # reuse the token only if still valid for at least another minute
        soon = pd.Timestamp.now(tz="UTC") + timedelta(minutes=1)
        if self._token is not None and self._token["exp"] > soon.timestamp():
            _log.info(f"Token still valid until {self._token['exp']}")
            return self._token["access_token"]

        _log.info("Requesting authentication token")
        result = httpx.post(
            "https://auth.opensky-network.org/auth/realms/"
            "opensky-network/protocol/openid-connect/token",
            data={
                "client_id": "trino-client",
                "grant_type": "password",
                "username": trino_username,
                "password": trino_password,
            },
            **kwargs,
        )

        if result.status_code in [400, 401]:
            self._token = None
            msg = "Authentication failing on trino"
            _log.warning(msg)
            return None

        result.raise_for_status()
        payload = result.json()
        self._token = {
            **payload,
            **jwt.decode(
                payload["access_token"],
                options={"verify_signature": False},
            ),
        }
        return payload["access_token"]

    def engine(self) -> Engine:
        use_jwt = self.auth == "jwt" or (
            self.auth == "auto" and self.host == "trino.opensky-network.org"
        )
        token = self.token() if use_jwt else None
        engine = create_engine(
            URL(
                self.host,
                port=443,
                user=trino_username,
                catalog=self.catalog,
                schema=self.schema,
                source="pyopensky",
            ),
            connect_args=dict(
                auth=JWTAuthentication(token)
                if token is not None
                else OAuth2Authentication(),
                http_scheme="https",
                user=self._token["preferred_username"]
                if token is not None and self._token is not None
                else trino_username,
                # https://github.com/trinodb/trino-python-client/discussions/456
                legacy_prepared_statements=True,
                session_properties=self.session_properties.copy(),
            ),
        )
        return engine

    @stamina.retry(
        on=(httpx.TransportError, httpcore.TimeoutException, OSError),
        attempts=5,
        wait_initial=1.0,
        wait_max=10.0,
    )
    def connect(self) -> Connection:
        return self.engine().connect()

    def query(
        self,
        query: str | TextClause | Select[*tuple[Any, ...]],
        cached: bool = True,
        compress: bool = False,
    ) -> pd.DataFrame:
        """Execute a query using the existing transport, lifecycle and cache.

        Prefer the bounded convenience methods when they express the request.
        This method does NOT add time or partition predicates to custom SQL:
        each outer/independent inner scan needs its own appropriate bounds.
        Aircraft or geographic filters and LIMIT do not replace partition keys.

        Before constructing custom queries, read
        ``.agents/skills/pyopensky/SKILL.md`` and its Markdown references:
        https://github.com/open-aviation/pyopensky/blob/master/.agents/skills/pyopensky/SKILL.md
        Keep cached=True; cached=False can delete an existing result and
        force a fresh query. Use traffic for post-download processing.
        """
        exec_kw = dict(stream_results=True)

        if isinstance(query, str):
            query = text(query)

        s = query.compile()
        sql_raw = str(s)
        params_raw = str(s.params)
        _log.debug("cache-key sql   repr: %r", sql_raw)
        _log.debug("cache-key params repr: %r", params_raw)
        query_str = f"{sql_raw}\n{params_raw}"
        query_str = query_str.replace("\r\n", "\n").replace("\r", "\n")
        # Old keys cannot identify which endpoint produced the cached rows.
        # Namespace every endpoint, including production, to avoid reusing
        # results fetched from another host, catalog or schema.
        endpoint = (self.host, self.catalog, self.schema)
        query_str += f"\nendpoint={endpoint!r}"
        if self.session_properties:
            properties = sorted(self.session_properties.items())
            query_str += f"\nsession_properties={properties}"
        _log.debug("cache-key final repr: %r", query_str)
        _log.info(f"Processing query {query_str}")

        digest = hashlib.md5(query_str.encode("utf8")).hexdigest()
        _log.debug("cache-key digest: %s", digest)
        suffix = ".parquet.gz" if compress else ".parquet"
        if (cache_file := (cache_path / digest).with_suffix(suffix)).exists():
            if cached:
                _log.info(f"Reading results from {cache_file}")
                df = pd.read_parquet(cache_file)
                df = df.convert_dtypes(dtype_backend="pyarrow")

                for column in df.select_dtypes(include=["datetime"]):
                    if df[column].dtype.pyarrow_dtype.tz is None:
                        df = df.assign(
                            **{column: df[column].dt.tz_localize("UTC")}
                        )
                return df
            else:
                cache_file.unlink(missing_ok=True)

        def execute(connect: Connection) -> CursorResult[Any] | DBAPIError:
            try:
                return connect.execute(query)
            except DBAPIError as exc:
                if isinstance(exc.orig, TrinoQueryError):
                    if exc.orig.error_name == "QUERY_QUEUE_FULL":
                        _log.error(limit_resources_msg)
                        return exc
                raise exc

        with contextlib.ExitStack() as stack:
            stack.enter_context(_terminate_as_exit())
            connect = stack.enter_context(
                self.connect().execution_options(**exec_kw)
            )
            # There are steps here, that will not appear in the progress bar
            # but that you can check on https://trino.opensky-network.org/ui/
            try:
                res = execute(connect)
            except (DBAPIError, HttpError) as exc:
                # HttpError is not a DB-API error: SQLAlchemy lets it through
                # unwrapped, other errors come wrapped in a DBAPIError
                cause = exc.orig if isinstance(exc, DBAPIError) else exc
                if not (isinstance(cause, HttpError) and "401" in str(cause)):
                    raise exc
                # The token was rejected (expired, revoked, clocks apart):
                # request a new one and try once more
                _log.warning("Trino rejected the token, requesting a new one")
                self._token = None
                connect = stack.enter_context(
                    self.connect().execution_options(**exec_kw)
                )
                res = execute(connect)

            # The point of this error is to limit the traceback to a minimum
            # If we raise the exception inside the try/except, we get a really
            # long traceback that could discourage users to read the errors.

            if isinstance(res, DBAPIError):
                raise RuntimeError(str(res.orig))

            # The query's page on the Trino web interface, with all its details
            if (cursor := res.cursor) is not None and (
                query_id := getattr(cursor, "query_id", None)
            ):
                tqdm.write(
                    f"Trino query {query_id}: "
                    f"https://{self.host}/ui/query.html?{query_id}",
                    file=sys.stderr,
                )

            try:
                chunks = list(self.process_result(res))
            except BaseException:
                # Interrupted (Ctrl-C, kill, an error): cancel the query on the
                # server too, or it runs on there until the end
                self.cancel(res)
                raise
            df = pd.concat(chunks) if chunks else pd.DataFrame()

        df = df.convert_dtypes(dtype_backend="pyarrow")
        for column in df.select_dtypes(include=["datetime"]):
            if df[column].dtype.pyarrow_dtype.tz is None:
                df = df.assign(**{column: df[column].dt.tz_localize("UTC")})

        if cached:
            _log.info(f"Saving results to {cache_file}")
            df.to_parquet(cache_file)

        return df

    @staticmethod
    def cancel(res: CursorResult[Any]) -> None:
        """Cancel the query behind a result on the Trino server."""
        cursor = res.cursor
        if cursor is None:
            return
        query_id = getattr(cursor, "query_id", None)
        try:
            cursor.cancel()
        except Exception as exc:  # cancelling is best effort
            _log.warning(f"Could not cancel Trino query {query_id}: {exc}")
            return
        tqdm.write(f"Trino query {query_id}: cancelled", file=sys.stderr)

    @staticmethod
    def server_status(stats: Mapping[str, Any]) -> str:
        """A short summary of the statistics Trino sends with each response.

        From the query's page on the Trino web interface: progress, splits,
        rows and bytes scanned.
        No estimate of the time left: while results stream, splits only
        complete as the client downloads their rows, so the progress lags
        behind and such an estimate is misleading.
        """
        size = tqdm.format_sizeof
        parts = []
        progress = stats.get("progressPercentage")
        if progress is not None:
            parts.append(f"server {progress:.1f}%")
        if total := stats.get("totalSplits"):
            done = stats.get("completedSplits", 0)
            parts.append(f"splits {done:,}/{total:,}")
        if rows := stats.get("processedRows"):
            scanned = size(stats.get("processedBytes", 0), "B", 1024)
            parts.append(f"scanned {size(rows)} rows, {scanned}")
        return " | ".join(parts)

    def process_result(
        self,
        res: CursorResult[Any],
        batch_size: int = 50_000,
    ) -> Iterable[pd.DataFrame]:
        # close() stops the worker once its fetch returns, without waiting
        # here: query() must be able to cancel a blocked fetch on interruption.
        with contextlib.closing(ThreadPool(processes=1)) as pool:
            async_result = pool.apply_async(res.fetchmany, (batch_size,))
            percentage = 0.0
            # Outside a terminal, one update a minute is enough.
            interval = 0.1 if sys.stderr.isatty() else 60.0

            def stats() -> Mapping[str, Any]:
                return getattr(res.cursor, "stats", None) or {}

            with tqdm(
                total=100,
                unit="%",
                mininterval=interval,
                bar_format=(
                    "{desc}: {percentage:3.0f}%|{bar}| [{elapsed}{postfix}]"
                ),
            ) as processing_bar:
                while not async_result.ready():
                    if res.cursor is not None:
                        current = stats()
                        processing_bar.set_description(
                            current.get("state", ""), refresh=False
                        )
                        new_percentage = (
                            current.get("progressPercentage") or 0.0
                        )
                        processing_bar.update(new_percentage - percentage)
                        percentage = new_percentage
                        processing_bar.set_postfix_str(
                            self.server_status(current), refresh=False
                        )
                    time.sleep(0.1)

                if res.cursor is not None:
                    current = stats()
                    new_percentage = current.get("progressPercentage") or 0.0
                    processing_bar.update(new_percentage - percentage)
                    processing_bar.set_description(current.get("state", ""))
                    processing_bar.set_postfix_str(self.server_status(current))

            # The download goes on while the server still scans: the server's
            # progress, next to the rows received, tells how far the query is
            with tqdm(
                unit="lines",
                unit_scale=True,
                desc="DOWNLOAD",
                mininterval=interval,
            ) as download_bar:
                sequence_rows = async_result.get()
                download_bar.update(len(sequence_rows))
                download_bar.set_postfix_str(self.server_status(stats()))
                yield pd.DataFrame.from_records(
                    sequence_rows, columns=res.keys()
                )

                while len(sequence_rows) == batch_size:
                    sequence_rows = res.fetchmany(batch_size)
                    download_bar.set_postfix_str(
                        self.server_status(stats()), refresh=False
                    )
                    download_bar.update(len(sequence_rows))
                    yield pd.DataFrame.from_records(
                        sequence_rows, columns=res.keys()
                    )

    ## Specific queries

    def stmt_where_str(
        self,
        stmt: Select[*tuple[Any, ...]],
        value: str | list[str] | None,
        *attr: InstrumentedAttribute[str] | InstrumentedAttribute[str | None],
    ) -> Select[*tuple[Any, ...]]:
        if len(attr) == 0:
            return stmt
        if isinstance(value, str):
            if value.find("%") >= 0 or value.find("_") >= 0:
                like = functools.reduce(or_, (a.like(value) for a in attr))
                stmt = stmt.where(like)
            else:
                equal = functools.reduce(or_, (a == value for a in attr))
                stmt = stmt.where(equal)
        elif isinstance(value, Iterable):
            is_in = functools.reduce(or_, (a.in_(list(value)) for a in attr))
            stmt = stmt.where(is_in)
        return stmt

    def flightlist(
        self,
        start: timelike,
        stop: timelike | None = None,
        *args: ColumnExpressionArgument[bool],
        departure_airport: str | list[str] | None = None,
        arrival_airport: str | list[str] | None = None,
        airport: str | list[str] | None = None,
        routes: list[tuple[str, str]] | None = None,
        callsign: str | list[str] | None = None,
        icao24: str | list[str] | None = None,
        cached: bool = True,
        compress: bool = False,
        limit: int | None = None,
        extra_columns: list[Any] | None = None,
        Table: Type[FlightsData4] | Type[FlightsData5] = FlightsData4,
        **kwargs: Any,
    ) -> pd.DataFrame | None:
        """Lists flights departing or arriving at a given airport.

        You may pass requests based on time ranges, callsigns, aircraft, areas,
        serial numbers for receivers, or airports of departure or arrival.

        The method builds appropriate SQL requests, caches results and formats
        data into a proper pandas DataFrame. Each call submits one query for
        the requested time window.

        :param start: a string (default to UTC), epoch or datetime (native
            Python or pandas)
        :param stop: a string (default to UTC), epoch or datetime (native Python
            or pandas), *by default, one day after start*

        More arguments to filter resulting data:

        :param departure_airport: a string for the ICAO identifier of the
            airport. Selects flights departing from the airport between the two
            timestamps;
        :param arrival_airport: a string for the ICAO identifier of the airport.
            Selects flights arriving at the airport between the two timestamps;
        :param airport: a string for the ICAO identifier of the airport. Selects
            flights departing from or arriving at the airport between the two
            timestamps;
        :param routes: exact directed (departure, arrival) ICAO airport pairs.
            Selects any of these pairs, combined with other filters using AND.
            An empty list selects no flights. Wildcards are not expanded;
        :param callsign: a string or a list of strings (wildcards
            accepted, _ for any character, % for any sequence of characters);
        :param icao24: a string or a list of strings identifying the transponder
            code of the aircraft;

        .. warning::

            - If departure_airport is set, timestamps constrain firstseen.
              Otherwise, including routes alone, they constrain lastseen;
            - If airport is set, ``departure_airport`` and ``arrival_airport``
              cannot be specified (a RuntimeException is raised).

        **Useful options for debug**

        :param cached: (default: True) switch to False to force a new request to
            the database regardless of the cached files. This option also
            deletes previous cache files;
        :param compress: (default: False) compress cache files. Reduces disk
            space occupied at the expense of slightly increased time
            to load.
        :param limit: maximum number of records requested, LIMIT keyword in SQL.

        """

        start_ts = to_datetime(start)
        stop_ts = (
            to_datetime(stop)
            if stop is not None
            else start_ts + pd.Timedelta("1D")
        )

        stmt = select(Table).with_only_columns(
            Table.icao24,
            Table.firstseen,
            Table.estdepartureairport,
            Table.lastseen,
            Table.estarrivalairport,
            Table.callsign,
            Table.day,
            *(extra_columns if extra_columns is not None else []),
        )

        stmt = self.stmt_where_str(stmt, icao24, Table.icao24)
        stmt = self.stmt_where_str(stmt, callsign, Table.callsign)
        stmt = self.stmt_where_str(
            stmt,
            departure_airport,
            Table.estdepartureairport,
        )
        stmt = self.stmt_where_str(
            stmt,
            arrival_airport,
            Table.estarrivalairport,
        )
        if airport is not None and arrival_airport is not None:
            raise RuntimeError("airport may not be set if arrival_airport is")
        if airport is not None and departure_airport is not None:
            raise RuntimeError("airport may not be set if departure_airport is")
        stmt = self.stmt_where_str(
            stmt,
            airport,
            Table.estdepartureairport,
            Table.estarrivalairport,
        )
        if routes is not None:
            stmt = stmt.where(
                tuple_(Table.estdepartureairport, Table.estarrivalairport).in_(
                    routes
                )
            )

        if departure_airport is not None:
            stmt = stmt.where(
                Table.firstseen >= start_ts,
                Table.firstseen <= stop_ts,
                Table.day >= start_ts.floor("1D"),
                Table.day < stop_ts.ceil("1D"),
            )
        else:
            stmt = stmt.where(
                Table.lastseen >= start_ts,
                Table.lastseen <= stop_ts,
                Table.day >= start_ts.floor("1D"),
                Table.day < stop_ts.ceil("1D"),
            )

        for condition in args:
            stmt = stmt.where(condition)

        if limit is not None:
            stmt = stmt.limit(limit)

        res = self.query(stmt, cached=cached, compress=compress)

        if res.shape[0] == 0:
            return None

        return res.rename(
            columns=dict(
                estarrivalairport="arrival",
                estdepartureairport="departure",
            )
        )

    def history(
        self,
        start: timelike,
        stop: timelike | None = None,
        *args: ColumnExpressionArgument[bool],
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
        selected_columns: tuple[str | SQLColumnExpression[Any], ...] = (),
        **kwargs: Any,
    ) -> pd.DataFrame | None:
        """Get Traffic from the OpenSky Trino database.

        Before constructing queries, read ``.agents/skills/pyopensky/SKILL.md``:
        https://github.com/open-aviation/pyopensky/blob/master/.agents/skills/pyopensky/SKILL.md
        This function already supplies state-vector time/hour and joined-flight
        day bounds. Only independent/custom inner scans need their own bounds.
        Keep cached=True and normally keep the default result columns.
        Use traffic for trajectory postprocessing after download.

        You may pass requests based on time ranges, callsigns, aircraft, areas,
        serial numbers for receivers, or airports of departure or arrival.

        The method builds appropriate SQL requests, caches results and formats
        data into a proper pandas DataFrame. Each call submits one query for
        the requested time window.

        :param start: a string (default to UTC), epoch or datetime (native
            Python or pandas)
        :param stop: a string (default to UTC), epoch or datetime (native Python
            or pandas), *by default, one day after start*

        More arguments to filter resulting data:

        :param callsign: a string or a list of strings (wildcards
            accepted, _ for any character, % for any sequence of characters);
        :param icao24: a string or a list of strings identifying the transponder
            code of the aircraft;
        :param serials: an integer or a list of integers identifying the sensors
            receiving the data;
        :param bounds: sets a geographical footprint. Either an **airspace or
            shapely shape** (requires the bounds attribute); or a **tuple of
            float** (west, south, east, north);
        :param selected_columns: specify the columns you want to retrieve. When
            empty, use all columns of the StateVectorsData4 table. You may
            specify strings, schema attributes or SQLAlchemy expressions such
            as labels and functions. Flight-column expressions automatically
            enable a flight join and are adapted to its bounded subquery.

        **Airports**

        The following options build more complicated requests by merging
        information from two tables in the Trino database, resp.
        ``state_vectors_data4`` and ``flights_data4``.

        :param departure_airport: an ICAO airport identifier or a list of
            identifiers. Filters the estimated departure airport;
        :param arrival_airport: an ICAO airport identifier or a list of
            identifiers. Filters the estimated arrival airport;
        :param airport: an ICAO airport identifier or a list of identifiers.
            Filters either estimated departure or arrival airport;
        :param routes: exact directed (departure, arrival) ICAO airport pairs.
            Selects any of these pairs, combined with other filters using AND.
            An empty list selects no flights. Wildcards are not expanded.
            Unlike separate airport lists, only the listed pairs are selected;
        :param time_buffer: (default: None) time buffer used to extend time
            bounds around each flight's firstseen and lastseen. State vectors
            are still clipped to start and stop. Ignored without a flight join;

        .. warning::

            - See :meth:`pyopensky.trino.flightlist` if you do not need any
              trajectory information.
            - start and stop constrain state-vector timestamps, not flight
              departure or arrival times. Overnight flights can be partial;
            - If airport is set, departure_airport and arrival_airport cannot be
              specified (a RuntimeException is raised).

        **Useful options for debug**

        :param cached: (default: True) switch to False to force a new request to
            the database regardless of the cached files. This option also
            deletes previous cache files;
        :param compress: (default: False) compress cache files. Reduces disk
            space occupied at the expense of slightly increased time
            to load.
        :param limit: maximum number of records requested, LIMIT keyword in SQL.

        """

        start_ts = to_datetime(start)
        stop_ts = (
            to_datetime(stop)
            if stop is not None
            else start_ts + pd.Timedelta("1D")
        )

        airports_params = [airport, departure_airport, arrival_airport]
        count_airports_params = sum(x is not None for x in airports_params)
        conditions = and_(*args) if args else None
        flight_conditions = conditions is not None and _requires_flight_join(
            conditions
        )
        flight_columns = any(
            (
                column.startswith("FlightsData4.")
                or (
                    column in FlightsData4.__table__.columns
                    and column not in StateVectorsData4.__table__.columns
                )
            )
            if isinstance(column, str)
            else _requires_flight_join(column)
            for column in selected_columns
        )
        flight_query = None
        fd4 = None

        if (
            count_airports_params == 0
            and routes is None
            and not flight_conditions
            and not flight_columns
        ):
            stmt = select(StateVectorsData4)
        else:
            # Keep every flight column available for alias adaptation. The
            # database can prune columns unused by the outer query.
            flight_table = select(FlightsData4).where(
                FlightsData4.day >= start_ts.floor("1D"),
                FlightsData4.day <= stop_ts.ceil("1D"),
            )

            flight_table = self.stmt_where_str(
                flight_table, icao24, FlightsData4.icao24
            )
            flight_table = self.stmt_where_str(
                flight_table, callsign, FlightsData4.callsign
            )
            flight_table = self.stmt_where_str(
                flight_table,
                departure_airport,
                FlightsData4.estdepartureairport,
            )
            flight_table = self.stmt_where_str(
                flight_table,
                arrival_airport,
                FlightsData4.estarrivalairport,
            )
            if airport is not None and arrival_airport is not None:
                raise RuntimeError(
                    "airport may not be set if arrival_airport is"
                )
            if airport is not None and departure_airport is not None:
                raise RuntimeError(
                    "airport may not be set if departure_airport is"
                )
            flight_table = self.stmt_where_str(
                flight_table,
                airport,
                FlightsData4.estdepartureairport,
                FlightsData4.estarrivalairport,
            )
            if routes is not None:
                flight_table = flight_table.where(
                    tuple_(
                        FlightsData4.estdepartureairport,
                        FlightsData4.estarrivalairport,
                    ).in_(routes)
                )

            flight_query = flight_table.subquery()
            fd4 = aliased(FlightsData4, alias=flight_query, adapt_on_names=True)

            if isinstance(time_buffer, str):
                time_buffer = cast(pd.Timedelta, pd.Timedelta(time_buffer))

            stmt = select(StateVectorsData4).join(
                flight_query,
                (fd4.icao24 == StateVectorsData4.icao24)
                & (fd4.callsign == StateVectorsData4.callsign),
            )

            if time_buffer is None:
                stmt = stmt.where(
                    StateVectorsData4.time >= fd4.firstseen,
                    StateVectorsData4.time <= fd4.lastseen,
                )
            else:
                stmt = stmt.where(
                    StateVectorsData4.time >= (fd4.firstseen - time_buffer),
                    StateVectorsData4.time <= (fd4.lastseen + time_buffer),
                )

        stmt = self.stmt_where_str(stmt, icao24, StateVectorsData4.icao24)
        stmt = self.stmt_where_str(stmt, callsign, StateVectorsData4.callsign)

        if bounds is not None:
            if isinstance(bounds, str):
                from cartes.osm import Nominatim

                bounds = cast(HasBounds, Nominatim.search(bounds))
                if bounds is None:
                    raise RuntimeError(f"'{bounds}' not found on Nominatim")

            if hasattr(bounds, "bounds"):
                # thinking of shapely bounds attribute (in this order)
                # I just don't want to add the shapely dependency here
                west, south, east, north = getattr(bounds, "bounds")
            else:
                assert isinstance(bounds, tuple)
                west, south, east, north = bounds

            stmt = stmt.where(
                StateVectorsData4.lon >= west,
                StateVectorsData4.lon <= east,
                StateVectorsData4.lat >= south,
                StateVectorsData4.lat <= north,
            )

        if serials is not None:
            if isinstance(serials, int):
                stmt = stmt.where(
                    func.contains(StateVectorsData4.serials, serials)
                )
            else:
                stmt = stmt.where(
                    func.arrays_overlap(
                        StateVectorsData4.serials, list(serials)
                    )
                )

        if conditions is not None:
            if flight_query is not None:
                conditions = _adapt_flight_expression(conditions, flight_query)
            stmt = stmt.where(conditions)

        stmt = stmt.where(
            StateVectorsData4.time >= start_ts,
            StateVectorsData4.time <= stop_ts,
            StateVectorsData4.hour >= start_ts.floor("1h"),
            StateVectorsData4.hour < stop_ts.ceil("1h"),
        )

        def transform_column(col: str) -> InstrumentedAttribute[Any]:
            if "." in col:
                table, column = col.split(".")
                MATCH = {
                    "StateVectorsData4": StateVectorsData4,
                    "FlightsData4": fd4,
                }
                return getattr(MATCH[table], column)
            if candidate := getattr(StateVectorsData4, col, None):
                return candidate
            if fd4 is not None and (candidate := getattr(fd4, col, None)):
                return candidate
            raise ValueError(f"Unknown column: {col}")

        if len(selected_columns) > 0:
            columns = [
                transform_column(col) if isinstance(col, str) else col
                for col in selected_columns
            ]
            # Let SQLAlchemy normalize ORM descriptors and composed SQL
            # expressions alike; neither .class_ nor __clause_element__ is
            # part of every valid projection's interface.
            projection = list(select(*columns).selected_columns)
            if flight_query is not None:
                projection = [
                    _adapt_flight_expression(col, flight_query)
                    for col in projection
                ]
            stmt = stmt.with_only_columns(*projection)

        if limit is not None:
            stmt = stmt.limit(limit)

        res = self.query(stmt, cached=cached, compress=compress)

        if res.shape[0] == 0:
            return None

        return res

    def _history_query(
        self,
        stmt: Select[*tuple[Any, ...]],
        Table: Type[Base],
        time_column: InstrumentedAttribute[Any],
        start: timelike,
        stop: timelike | None,
        *,
        bounds: (str | HasBounds | tuple[float, float, float, float] | None),
        cached: bool,
        compress: bool,
        limit: int | None,
        selected_columns: tuple[
            InstrumentedAttribute[Any] | ColumnElement[Any] | str, ...
        ],
    ) -> pd.DataFrame | None:
        """Apply source-independent history filters without changing units."""
        start_ts = to_datetime(start)
        stop_ts = (
            to_datetime(stop)
            if stop is not None
            else start_ts + pd.Timedelta("1D")
        )
        table = Table.__table__
        stmt = stmt.where(
            time_column >= start_ts,
            time_column < stop_ts,
            table.c.hour >= start_ts.floor("1h"),
            table.c.hour < stop_ts.ceil("1h"),
        )

        if bounds is not None:
            if isinstance(bounds, str):
                from cartes.osm import Nominatim

                place = Nominatim.search(bounds)
                if place is None:
                    raise RuntimeError(f"'{bounds}' not found on Nominatim")
                bounds = cast(HasBounds, place)
            if hasattr(bounds, "bounds"):
                west, south, east, north = getattr(bounds, "bounds")
            else:
                assert isinstance(bounds, tuple)
                west, south, east, north = bounds
            stmt = stmt.where(
                table.c.lon >= west,
                table.c.lon <= east,
                table.c.lat >= south,
                table.c.lat <= north,
            )

        if selected_columns:
            columns = []
            for column in selected_columns:
                if isinstance(column, str):
                    name = column
                    if "." in name:
                        prefix, name = name.split(".", 1)
                        if prefix != Table.__name__:
                            raise ValueError(f"Unknown column: {column}")
                    if name not in table.c:
                        raise ValueError(f"Unknown column: {column}")
                    column = table.c[name]
                columns.append(column)
            stmt = stmt.with_only_columns(*columns)

        # An accidental reference to another schema must not introduce an
        # implicit, unbounded cross join. Explicit subqueries remain valid.
        sources = stmt.get_final_froms()
        if len(sources) != 1 or not sources[0].is_derived_from(table):
            raise ValueError(
                f"Conditions and selected_columns must refer to "
                f"{Table.__name__}; use query() for joins"
            )
        if limit is not None:
            stmt = stmt.limit(limit)
        result = self.query(stmt, cached=cached, compress=compress)
        return None if result.empty else result

    def history_adsc(
        self,
        start: timelike,
        stop: timelike | None = None,
        *args: ColumnExpressionArgument[bool],
        callsign: str | list[str] | None = None,
        icao24: str | list[str] | None = None,
        bounds: (
            str | HasBounds | tuple[float, float, float, float] | None
        ) = None,
        cached: bool = True,
        compress: bool = False,
        limit: int | None = None,
        selected_columns: tuple[
            InstrumentedAttribute[Any] | ColumnElement[Any] | str, ...
        ] = (),
    ) -> pd.DataFrame | None:
        """Download ADS-C observations from readsb_adsc_sv in stored units.

        The signature follows history(), without receiver or flight-join
        options. start is inclusive, stop exclusive; stop defaults to one day
        after start. Both observation time and hourly partitions are bounded.
        Results are DataFrames, or None when no observations match.

        No unit conversion is performed: velocity is in knots, baroaltitude
        in feet and vertrate in feet/minute, unlike history()'s SI values.
        time remains fractional epoch seconds. Callsigns retain stored
        whitespace; filters do not add ADS-B padding. Bounds use west, south,
        east, north, a bounds-bearing object, or a Nominatim place name.

        selected_columns accepts names, attributes and SQLAlchemy expressions
        for ReadsbAdscStateVectors. Additional conditions go through args.
        The full source payload, including freshness fields such as seen_pos,
        is available separately with query() and ReadsbAdscState.
        """
        stmt = select(ReadsbAdscStateVectors).where(*args)
        stmt = self.stmt_where_str(
            stmt, callsign, ReadsbAdscStateVectors.callsign
        )
        stmt = self.stmt_where_str(stmt, icao24, ReadsbAdscStateVectors.icao24)
        return self._history_query(
            stmt,
            ReadsbAdscStateVectors,
            ReadsbAdscStateVectors.time,
            start,
            stop,
            bounds=bounds,
            cached=cached,
            compress=compress,
            limit=limit,
            selected_columns=selected_columns,
        )

    def history_mlat(
        self,
        start: timelike,
        stop: timelike | None = None,
        *args: ColumnExpressionArgument[bool],
        icao24: str | list[str] | None = None,
        bounds: (
            str | HasBounds | tuple[float, float, float, float] | None
        ) = None,
        cached: bool = True,
        compress: bool = False,
        limit: int | None = None,
        selected_columns: tuple[
            InstrumentedAttribute[Any] | ColumnElement[Any] | str, ...
        ] = (),
    ) -> pd.DataFrame | None:
        """Download sparse readsb_mlat_sv positions without unit conversion.

        Like history_adsc(), queries use inclusive start, exclusive stop
        (defaulting to one day later), and bounded hourly partitions. time
        remains fractional epoch seconds. Returns a DataFrame or None.

        Only time, icao24, lat, lon and hour are available. No altitude,
        callsign or velocity is synthesized. Bounds, selected_columns and
        SQLAlchemy conditions follow history_adsc(), using the
        ReadsbMlatStateVectors model. Receiver and flight-join options are
        not supported. Query ReadsbMlatState for the source message counter.
        """
        stmt = self.stmt_where_str(
            select(ReadsbMlatStateVectors).where(*args),
            icao24,
            ReadsbMlatStateVectors.icao24,
        )
        return self._history_query(
            stmt,
            ReadsbMlatStateVectors,
            ReadsbMlatStateVectors.time,
            start,
            stop,
            bounds=bounds,
            cached=cached,
            compress=compress,
            limit=limit,
            selected_columns=selected_columns,
        )

    def flarm(
        self,
        start: timelike,
        stop: timelike | None = None,
        *args: ColumnExpressionArgument[bool],
        sensor_name: str | list[str] | None = None,
        cached: bool = True,
        compress: bool = False,
        limit: int | None = None,
        correct_only: bool = True,
        extra_columns: tuple[InstrumentedAttribute[Any], ...] = (),
        **kwargs: Any,
    ) -> pd.DataFrame | None:
        start_ts = to_datetime(start)
        stop_ts = (
            to_datetime(stop)
            if stop is not None
            else start_ts + pd.Timedelta("1D")
        )
        stmt = select(FlarmRaw).with_only_columns(
            FlarmRaw.sensoraltitude,
            FlarmRaw.sensorlatitude,
            FlarmRaw.sensorlongitude,
            FlarmRaw.sensorname,
            FlarmRaw.timestamp,
            FlarmRaw.timeatserver,
            FlarmRaw.timeatsensor,
            FlarmRaw.rawmessage,
            *extra_columns,
        )
        if correct_only:
            stmt = stmt.where(FlarmRaw.crccorrect)
            stmt = stmt.where(FlarmRaw.rawmessage.is_not(None))

        if sensor_name is not None:
            stmt = self.stmt_where_str(stmt, sensor_name, FlarmRaw.sensorname)

        for condition in args:
            stmt = stmt.where(condition)

        stmt = stmt.where(
            FlarmRaw.timestamp >= start_ts,
            FlarmRaw.timestamp <= stop_ts,
            FlarmRaw.hour >= start_ts.floor("1h"),
            FlarmRaw.hour < stop_ts.ceil("1h"),
        )

        if limit is not None:
            stmt = stmt.limit(limit)

        res = self.query(stmt, cached=cached, compress=compress)

        if res.shape[0] == 0:
            return None

        return res

    def history_df18(
        self,
        start: timelike,
        stop: timelike | None = None,
        *args: ColumnExpressionArgument[bool],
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
        selected_columns: tuple[
            InstrumentedAttribute[Any] | ColumnElement[Any] | str, ...
        ] = (),
    ) -> pd.DataFrame | None:
        """Download decoded DF18 observations in the units stored in Trino.

        Like history_adsc(), queries bound time and hourly partitions and
        return a DataFrame or None. start is inclusive, stop exclusive and
        defaults to one day after start. The time column is mintime, not time.
        No trajectory reconstruction or unit conversion is performed.

        DF18 includes non-transponder ADS-B, TIS-B and ADS-R. The address
        filter is deliberately not named icao24: preserve cf and addresstype
        when interpreting identifiers. Bounds restrict position-bearing rows
        and exclude observations without coordinates. All message kinds are
        included unless explicitly filtered.

        address, callsign and message_kind accept strings or lists of strings;
        single strings support SQL wildcards. control_field accepts an integer
        or an iterable of integers. Callsign comparisons use the DF18 model's
        ADS-B padding rules. selected_columns accepts mapped names, attributes
        and SQLAlchemy expressions for Df18Data4; the default returns every
        server column, including fields not yet modeled in schema_dev.

        Use Trino() for production or configure the development host. Receiver
        and flight-join options are not supported. This replaces the
        unreleased df18_messages() name without a compatibility alias.
        """
        from .schema_dev import Df18Data4

        # Keep every server column by default while the model is experimental.
        stmt = select(literal_column("*")).select_from(Df18Data4).where(*args)
        stmt = self.stmt_where_str(stmt, callsign, Df18Data4.callsign)
        stmt = self.stmt_where_str(stmt, address, Df18Data4.address)
        stmt = self.stmt_where_str(stmt, message_kind, Df18Data4.msgkind)
        if control_field is not None:
            values = (
                [control_field]
                if isinstance(control_field, int)
                else list(control_field)
            )
            stmt = stmt.where(Df18Data4.cf.in_(values))
        return self._history_query(
            stmt,
            Df18Data4,
            Df18Data4.mintime,
            start,
            stop,
            bounds=bounds,
            cached=cached,
            compress=compress,
            limit=limit,
            selected_columns=selected_columns,
        )

    def rawdata(
        self,
        start: timelike,
        stop: timelike | None = None,
        *args: ColumnExpressionArgument[bool],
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
        Table: RawTable = RollcallRepliesData4,
        extra_columns: tuple[InstrumentedAttribute[Any], ...] = (),
        **kwargs: Any,
    ) -> pd.DataFrame | None:
        """Get raw message from the OpenSky Trino database.

        Before constructing queries, read ``.agents/skills/pyopensky/SKILL.md``:
        https://github.com/open-aviation/pyopensky/blob/master/.agents/skills/pyopensky/SKILL.md
        This function already supplies mintime/hour and joined-flight day
        bounds; independent/custom inner scans need their own predicates.
        Keep cached=True and reuse supported decoders, then use traffic
        for postprocessing after download.

        You may pass requests based on time ranges, callsigns, aircraft, areas,
        serial numbers for receivers, or airports of departure or arrival.

        The method builds appropriate SQL requests, caches results and formats
        data into a proper pandas DataFrame. Each call submits one query for
        the requested time window.


        :param start: a string (default to UTC), epoch or datetime (native
            Python or pandas)
        :param stop: a string (default to UTC), epoch or datetime (native Python
            or pandas), *by default, one day after start*

        More arguments to filter resulting data:

        :param callsign: a string or a list of strings (wildcards
            accepted, _ for any character, % for any sequence of characters);
        :param icao24: a string or a list of strings identifying the transponder
            code of the aircraft;
        :param serials: an integer or a list of integers identifying the sensors
            receiving the data;
        :param bounds: sets a geographical footprint. Either an **airspace or
            shapely shape** (requires the bounds attribute); or a **tuple of
            float** (west, south, east, north);

        **Airports**

        The following options build more complicated requests by merging
        information from two tables in the Trino database, resp.
        ``rollcall_replies_data4`` and ``flights_data4``.

        :param departure_airport: an ICAO airport identifier or a list of
            identifiers. Filters the estimated departure airport;
        :param arrival_airport: an ICAO airport identifier or a list of
            identifiers. Filters the estimated arrival airport;
        :param airport: an ICAO airport identifier or a list of identifiers.
            Filters either estimated departure or arrival airport;
        :param routes: exact directed (departure, arrival) ICAO airport pairs.
            Selects any of these pairs, combined with other airport and icao24
            filters using AND. An empty list selects no flights. Wildcards
            are not expanded;
        :param extra_columns: additional raw table columns, or FlightsData4
            columns from the joined flight table;

        .. warning::

            - start and stop constrain raw-message timestamps, not flight
              departure or arrival times;
            - If airport is set, departure_airport and arrival_airport cannot be
              specified (a RuntimeException is raised).
            - Select only one of flight metadata (airports, routes or flight
              conditions/columns), geographical bounds, or callsign.

        **Useful options for debug**

        :param cached: (default: True) switch to False to force a new request to
            the database regardless of the cached files. This option also
            deletes previous cache files;
        :param compress: (default: False) compress cache files. Reduces disk
            space occupied at the expense of slightly increased time
            to load.
        :param limit: maximum number of records requested, LIMIT keyword in SQL.

        """

        start_ts = to_datetime(start)
        stop_ts = (
            to_datetime(stop)
            if stop is not None
            else start_ts + pd.Timedelta("1D")
        )

        airports_params = [airport, departure_airport, arrival_airport]
        count_airports_params = sum(x is not None for x in airports_params)
        conditions = and_(*args) if args else None
        flight_conditions = conditions is not None and _requires_flight_join(
            conditions
        )
        has_flights = (
            count_airports_params > 0
            or routes is not None
            or flight_conditions
            or any(column.class_ is FlightsData4 for column in extra_columns)
        )
        only_one_valid = [
            has_flights,
            bounds is not None,
            callsign is not None,
            # serials is not None,
        ]

        if sum(only_one_valid) > 1:
            raise RuntimeError(
                "Filter on only one among: airports/routes/flight metadata, "
                "bounds, callsign"
            )

        stmt = None
        if sum(only_one_valid) == 0:
            stmt = (
                select(Table.__table__)
                .with_only_columns(
                    Table.mintime,
                    Table.rawmsg,
                    Table.icao24,
                    *extra_columns,
                )
                .where(Table.rawmsg.is_not(None))
            )
        elif has_flights:
            flight_table = select(FlightsData4).where(
                FlightsData4.day >= start_ts.floor("1D"),
                FlightsData4.day <= stop_ts.ceil("1D"),
            )

            flight_table = self.stmt_where_str(
                flight_table, icao24, FlightsData4.icao24
            )
            flight_table = self.stmt_where_str(
                flight_table, callsign, FlightsData4.callsign
            )
            flight_table = self.stmt_where_str(
                flight_table,
                departure_airport,
                FlightsData4.estdepartureairport,
            )
            flight_table = self.stmt_where_str(
                flight_table,
                arrival_airport,
                FlightsData4.estarrivalairport,
            )
            if airport is not None and arrival_airport is not None:
                raise RuntimeError(
                    "airport may not be set if arrival_airport is"
                )
            if airport is not None and departure_airport is not None:
                raise RuntimeError(
                    "airport may not be set if departure_airport is"
                )
            flight_table = self.stmt_where_str(
                flight_table,
                airport,
                FlightsData4.estdepartureairport,
                FlightsData4.estarrivalairport,
            )
            if routes is not None:
                flight_table = flight_table.where(
                    tuple_(
                        FlightsData4.estdepartureairport,
                        FlightsData4.estarrivalairport,
                    ).in_(routes)
                )
            flight_query = flight_table.subquery()
            fd4 = aliased(FlightsData4, alias=flight_query, adapt_on_names=True)
            stmt = (
                select(Table.__table__)
                .join(flight_query, (Table.icao24 == fd4.icao24))
                .where(
                    Table.mintime >= fd4.firstseen,
                    Table.mintime <= fd4.lastseen,
                    Table.rawmsg.is_not(None),
                )
            )
        else:
            flight_table = (
                select(
                    func.min(StateVectorsData4.time).label("firstseen"),
                    func.max(StateVectorsData4.time).label("lastseen"),
                    StateVectorsData4.icao24,
                )
                .group_by(StateVectorsData4.icao24)
                .where(
                    StateVectorsData4.hour >= start_ts.floor("1h"),
                    StateVectorsData4.hour <= stop_ts.ceil("1h"),
                    StateVectorsData4.time >= start_ts,
                    StateVectorsData4.time <= stop_ts,
                )
            )
            if bounds is not None:
                if isinstance(bounds, str):
                    from cartes.osm import Nominatim

                    bounds = cast(HasBounds, Nominatim.search(bounds))
                    if bounds is None:
                        raise RuntimeError(f"'{bounds}' not found on Nominatim")

                if hasattr(bounds, "bounds"):
                    # thinking of shapely bounds attribute (in this order)
                    # I just don't want to add the shapely dependency here
                    west, south, east, north = getattr(bounds, "bounds")
                else:
                    assert isinstance(bounds, tuple)
                    west, south, east, north = bounds

                flight_table = flight_table.where(
                    StateVectorsData4.lon >= west,
                    StateVectorsData4.lon <= east,
                    StateVectorsData4.lat >= south,
                    StateVectorsData4.lat <= north,
                )

            if callsign is not None:
                flight_table = self.stmt_where_str(
                    flight_table, callsign, StateVectorsData4.callsign
                )

            flight_query = flight_table.subquery()
            fd4 = aliased(FlightsData4, alias=flight_query, adapt_on_names=True)
            stmt = (
                select(Table.__table__)
                .join(flight_query, (Table.icao24 == fd4.icao24))
                .where(
                    Table.mintime >= fd4.firstseen,
                    Table.mintime <= fd4.lastseen,
                    Table.rawmsg.is_not(None),
                )
            )

        if has_flights:
            adapter = ClauseAdapter(flight_query)
            stmt = stmt.add_columns(
                *(
                    adapter.traverse(column.__clause_element__())
                    for column in extra_columns
                    if column.class_ is FlightsData4
                )
            )
            if conditions is not None:
                conditions = _adapt_flight_expression(conditions, flight_query)
        if conditions is not None:
            stmt = stmt.where(conditions)

        stmt = self.stmt_where_str(stmt, icao24, Table.icao24)

        stmt = stmt.where(
            Table.mintime >= start_ts,
            Table.mintime <= stop_ts,
            Table.hour >= start_ts.floor("1h"),
            Table.hour < stop_ts.ceil("1h"),
        )

        if limit is not None:
            stmt = stmt.limit(limit)

        res = self.query(stmt, cached=cached, compress=compress)

        if res.shape[0] == 0:
            return None

        return res

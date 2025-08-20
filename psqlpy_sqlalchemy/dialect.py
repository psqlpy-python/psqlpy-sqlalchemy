from __future__ import annotations

from types import ModuleType
import typing as t
from collections import deque

import psqlpy
from psqlpy import row_factories
from sqlalchemy import URL, util
from sqlalchemy.connectors.asyncio import (
    AsyncAdapt_dbapi_connection,
    AsyncAdapt_dbapi_cursor,
    AsyncAdapt_dbapi_ss_cursor,
)
from sqlalchemy.dialects.postgresql.base import INTERVAL, PGDialect, PGExecutionContext
from sqlalchemy.dialects.postgresql.json import JSONPathType
from sqlalchemy.sql import sqltypes
from sqlalchemy.util.concurrency import await_only

if t.TYPE_CHECKING:
    from sqlalchemy.engine.interfaces import DBAPICursor, _DBAPICursorDescription

# ---------- Type Aliases ----------
Row = t.Tuple[t.Any, ...]
Rows = t.Tuple[Row, ...]


# ---------- PG-specific colspecs ----------
class _PGString(sqltypes.String):
    render_bind_cast: t.ClassVar[bool] = True


class _PGJSONIntIndexType(sqltypes.JSON.JSONIntIndexType):
    __visit_name__ = "json_int_index"
    render_bind_cast: t.ClassVar[bool] = True


class _PGJSONStrIndexType(sqltypes.JSON.JSONStrIndexType):
    __visit_name__ = "json_str_index"
    render_bind_cast: t.ClassVar[bool] = True


class _PGJSONPathType(JSONPathType):
    pass


class _PGInterval(INTERVAL):
    render_bind_cast: t.ClassVar[bool] = True


class _PGTimeStamp(sqltypes.DateTime):
    render_bind_cast: t.ClassVar[bool] = True


class _PGDate(sqltypes.Date):
    render_bind_cast: t.ClassVar[bool] = True


class _PGTime(sqltypes.Time):
    render_bind_cast: t.ClassVar[bool] = True


class _PGInteger(sqltypes.Integer):
    render_bind_cast: t.ClassVar[bool] = True


class _PGSmallInteger(sqltypes.SmallInteger):
    render_bind_cast: t.ClassVar[bool] = True


class _PGNullType(sqltypes.NullType):
    render_bind_cast: t.ClassVar[bool] = True


class _PGBigInteger(sqltypes.BigInteger):
    render_bind_cast: t.ClassVar[bool] = True


class _PGBoolean(sqltypes.Boolean):
    render_bind_cast: t.ClassVar[bool] = True


# ---------- Execution context ----------
class PGExecutionContext_psqlpy(PGExecutionContext):
    def create_server_side_cursor(self) -> "DBAPICursor":
        return self._dbapi_connection.cursor(server_side=True)


# ---------- Async cursors ----------
class AsyncAdapt_psqlpy_cursor(AsyncAdapt_dbapi_cursor):
    __slots__ = (
        "_arraysize",
        "_description",
        "_invalidate_schema_cache_asof",
        "_rowcount",
        "_rows",
        "_cursor",
        "_adapt_connection",
        "_connection",
    )

    _adapt_connection: "AsyncAdapt_psqlpy_connection"
    _connection: psqlpy.Connection
    _rows: t.Deque[Row]
    _cursor: t.Optional[psqlpy.Cursor]

    def __init__(self, adapt_connection: AsyncAdapt_dbapi_connection) -> None:
        self._adapt_connection = t.cast("AsyncAdapt_psqlpy_connection", adapt_connection)
        self._connection = t.cast(psqlpy.Connection, adapt_connection._connection)
        self._rows = deque()
        self._description: t.Optional["_DBAPICursorDescription"] = None
        self._arraysize: int = 1
        self._rowcount: int = -1
        self._invalidate_schema_cache_asof: int = 0
        self._cursor = None

    async def _prepare_execute(
        self,
        querystring: str,
        parameters: t.Union[t.Sequence[t.Any], t.Mapping[str, t.Any], None] = None,
    ) -> None:
        if self._adapt_connection._transaction:
            await self._adapt_connection._start_transaction()

        prepared_stmt = await self._connection.prepare(
            querystring=querystring,
            parameters=parameters,
        )
        self._description = t.cast(
            "_DBAPICursorDescription",
            [
                (column.name, column.table_oid, None, None, None, None, None)
                for column in prepared_stmt.columns()
            ],
        )

        if self.server_side:
            self._cursor = self._connection.cursor(querystring, parameters)
            await self._cursor.start()
            self._rowcount = -1
            return

        results = await prepared_stmt.execute()
        rows: Rows = tuple(
            tuple(value for _, value in row)
            for row in results.row_factory(row_factories.tuple_row)
        )
        self._rows = deque(rows)

    @property
    def description(self) -> "t.Optional[_DBAPICursorDescription]":
        return self._description

    @property
    def rowcount(self) -> int:
        return self._rowcount

    @property
    def arraysize(self) -> int:
        return self._arraysize

    @arraysize.setter
    def arraysize(self, value: int) -> None:
        self._arraysize = value

    async def _executemany(
        self,
        operation: str,
        seq_of_parameters: t.Sequence[t.Sequence[t.Any]],
    ) -> None:
        adapt_connection = self._adapt_connection
        self._description = None

        if not adapt_connection._started:
            await adapt_connection._start_transaction()

        await self._connection.execute_many(
            operation,
            seq_of_parameters,
            True,
        )

    def execute(
        self,
        operation: str,
        parameters: t.Union[t.Sequence[t.Any], t.Mapping[str, t.Any], None] = None,
    ) -> None:
        await_only(self._prepare_execute(operation, parameters))

    def executemany(
        self, operation: str, seq_of_parameters: t.Sequence[t.Sequence[t.Any]]
    ) -> None:
        await_only(self._executemany(operation, seq_of_parameters))

    def setinputsizes(self, *inputsizes: t.Any) -> t.NoReturn:
        raise NotImplementedError


class AsyncAdapt_psqlpy_ss_cursor(
    AsyncAdapt_dbapi_ss_cursor,
    AsyncAdapt_psqlpy_cursor,
):
    _cursor: psqlpy.Cursor

    def __init__(self, adapt_connection: AsyncAdapt_psqlpy_connection) -> None:
        self._adapt_connection = adapt_connection
        self._connection = adapt_connection._connection
        self.await_ = adapt_connection.await_
        self._cursor = self._connection.cursor()

    def _convert_result(self, result: psqlpy.QueryResult) -> Rows:
        return tuple(
            tuple(value for _, value in row)
            for row in result.row_factory(row_factories.tuple_row)
        )

    def close(self) -> None:
        if self._cursor is not None:
            self._cursor.close()
            self._cursor = None  # type: ignore[assignment]

    def fetchone(self) -> Rows:
        result = self.await_(self._cursor.fetchone())
        return self._convert_result(result)

    def fetchmany(self, size: t.Optional[int] = None) -> Rows:
        result = self.await_(self._cursor.fetchmany(size=size))
        return self._convert_result(result)

    def fetchall(self) -> Rows:
        result = self.await_(self._cursor.fetchall())
        return self._convert_result(result)

    def __iter__(self) -> t.Iterator[Rows]:
        iterator = self._cursor.__aiter__()
        while True:
            try:
                result = self.await_(iterator.__anext__())
                rows = self._convert_result(result)
                yield rows
            except StopAsyncIteration:
                break


# ---------- Async connection ----------
class AsyncAdapt_psqlpy_connection(AsyncAdapt_dbapi_connection):
    _cursor_cls: t.Type[AsyncAdapt_psqlpy_cursor] = AsyncAdapt_psqlpy_cursor
    _ss_cursor_cls: t.Type[AsyncAdapt_psqlpy_ss_cursor] = AsyncAdapt_psqlpy_ss_cursor

    _connection: psqlpy.Connection

    __slots__ = (
        "_invalidate_schema_cache_asof",
        "_isolation_setting",
        "_prepared_statement_cache",
        "_prepared_statement_name_func",
        "_started",
        "_transaction",
        "deferrable",
        "isolation_level",
        "readonly",
    )

    # attributes managed here or by base:
    _invalidate_schema_cache_asof: int
    _isolation_setting: t.Optional[psqlpy.IsolationLevel]
    _prepared_statement_cache: t.Any
    _prepared_statement_name_func: t.Any
    _started: bool
    _transaction: t.Optional[psqlpy.Transaction]
    deferrable: bool
    isolation_level: t.Optional[psqlpy.IsolationLevel]
    readonly: t.Union[bool, psqlpy.ReadVariant]

    def __init__(self, dbapi: t.Any, connection: psqlpy.Connection) -> None:
        super().__init__(dbapi, connection)
        self.isolation_level = self._isolation_setting = None
        self.readonly = False
        self.deferrable = False
        self._transaction = None
        self._started = False

    async def _start_transaction(self) -> None:
        transaction = self._connection.transaction()
        await transaction.begin()
        self._transaction = transaction

    def set_isolation_level(self, level: t.Optional[psqlpy.IsolationLevel]) -> None:
        self.isolation_level = self._isolation_setting = level

    def rollback(self) -> None:
        await_only(self._connection.rollback())
        self._transaction = None

    def commit(self) -> None:
        await_only(self._connection.commit())
        self._transaction = None

    def close(self) -> None:
        self.rollback()
        self._connection.close()

    def cursor(self, server_side: bool = False) -> t.Union[
        AsyncAdapt_psqlpy_ss_cursor, AsyncAdapt_psqlpy_cursor
    ]:
        if server_side:
            return self._ss_cursor_cls(self)
        return self._cursor_cls(self)


# ---------- DBAPI facade ----------
class PSQLPyAdaptDBAPI:
    paramstyle: t.ClassVar[str] = "numeric_dollar"

    def __init__(self, psqlpy_mod: ModuleType) -> None:
        self.psqlpy = psqlpy_mod
        self.paramstyle = "numeric_dollar"

        for k, v in self.psqlpy.__dict__.items():
            if k != "connect":
                self.__dict__[k] = v

    def connect(self, *arg: t.Any, **kw: t.Any) -> AsyncAdapt_psqlpy_connection:
        creator_fn = kw.pop("async_creator_fn", self.psqlpy.connect)
        conn = t.cast(psqlpy.Connection, await_only(creator_fn(*arg, **kw)))
        return AsyncAdapt_psqlpy_connection(self, conn)


# ---------- Dialect ----------
class PSQLPyAsyncDialect(PGDialect):
    driver: t.ClassVar[str] = "psqlpy"
    is_async: t.ClassVar[bool] = True

    execution_ctx_cls: t.ClassVar[t.Type[PGExecutionContext]] = PGExecutionContext_psqlpy
    supports_statement_cache: t.ClassVar[bool] = True
    supports_server_side_cursors: t.ClassVar[bool] = True
    default_paramstyle: t.ClassVar[str] = "numeric_dollar"
    supports_sane_multi_rowcount: t.ClassVar[bool] = True

    colspecs: t.ClassVar[t.Dict[t.Any, t.Any]] = util.update_copy(
        PGDialect.colspecs,
        {
            sqltypes.String: _PGString,
            sqltypes.JSON.JSONPathType: _PGJSONPathType,
            sqltypes.JSON.JSONIntIndexType: _PGJSONIntIndexType,
            sqltypes.JSON.JSONStrIndexType: _PGJSONStrIndexType,
            sqltypes.Interval: _PGInterval,
            INTERVAL: _PGInterval,
            sqltypes.Date: _PGDate,
            sqltypes.DateTime: _PGTimeStamp,
            sqltypes.Time: _PGTime,
            sqltypes.Integer: _PGInteger,
            sqltypes.SmallInteger: _PGSmallInteger,
            sqltypes.BigInteger: _PGBigInteger,
        },
    )

    @classmethod
    def import_dbapi(cls) -> ModuleType:
        return t.cast(ModuleType, PSQLPyAdaptDBAPI(__import__("psqlpy")))

    @util.memoized_property
    def _isolation_lookup(self) -> t.Dict[str, psqlpy.IsolationLevel]:
        return {
            "READ COMMITTED": psqlpy.IsolationLevel.ReadCommitted,
            "REPEATABLE READ": psqlpy.IsolationLevel.RepeatableRead,
            "SERIALIZABLE": psqlpy.IsolationLevel.Serializable,
        }

    def set_isolation_level(
        self,
        dbapi_connection: AsyncAdapt_psqlpy_connection,
        level: str,
    ) -> None:
        dbapi_connection.set_isolation_level(self._isolation_lookup[level])

    def set_readonly(self, connection: AsyncAdapt_psqlpy_connection, value: bool) -> None:
        if value is True:
            connection.readonly = psqlpy.ReadVariant.ReadOnly
        else:
            connection.readonly = psqlpy.ReadVariant.ReadWrite

    def get_readonly(self, connection: AsyncAdapt_psqlpy_connection) -> t.Union[bool, psqlpy.ReadVariant]:
        return connection.readonly

    def set_deferrable(self, connection: AsyncAdapt_psqlpy_connection, value: bool) -> None:
        connection.deferrable = value

    def get_deferrable(self, connection: AsyncAdapt_psqlpy_connection) -> bool:
        return connection.deferrable

    def create_connect_args(
        self,
        url: URL,
    ) -> t.Tuple[t.Sequence[str], t.MutableMapping[str, t.Any]]:
        opts = url.translate_connect_args()
        return (
            [],
            {
                "host": opts.get("host"),
                "port": opts.get("port"),
                "username": opts.get("username"),
                "db_name": opts.get("database"),
                "password": opts.get("password"),
            },
        )


dialect: PSQLPyAsyncDialect = PSQLPyAsyncDialect()

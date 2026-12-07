import asyncio
from contextlib import asynccontextmanager
from datetime import date, datetime
from unittest.mock import AsyncMock

import pytest

from asynch.cursors import DictCursor
from asynch.errors import ProgrammingError, ServerException, TypeMismatchError
from asynch.proto.connection import Connection as ProtoConnection

pytestmark = pytest.mark.asyncio


TABLE_NAME = "test.upstream_insert"


async def _execute(conn, query, args=None, **kwargs):
    return await conn._connection.execute(query, args=args, **kwargs)


@asynccontextmanager
async def create_table(conn, columns):
    await _execute(conn, f"DROP TABLE IF EXISTS {TABLE_NAME}")
    await _execute(conn, f"CREATE TABLE {TABLE_NAME} ({columns}) ENGINE=Memory")
    try:
        yield
    finally:
        await _execute(conn, f"DROP TABLE IF EXISTS {TABLE_NAME}")


async def test_type_mismatch(conn):
    async with create_table(conn, "a Float32"):
        with pytest.raises(TypeMismatchError):
            await _execute(
                conn,
                f"INSERT INTO {TABLE_NAME} (a) VALUES",
                [(date(2012, 10, 25),)],
            )


async def test_no_such_column(conn):
    async with create_table(conn, "a Float32"):
        with pytest.raises(ServerException):
            await _execute(conn, f"INSERT INTO {TABLE_NAME} (b) VALUES", [(1,)])


async def test_data_malformed_rows(conn):
    async with create_table(conn, "a Int8"):
        with pytest.raises(TypeError):
            await _execute(conn, f"INSERT INTO {TABLE_NAME} (a) VALUES", [1])


async def test_data_less_columns_then_expected(conn):
    async with create_table(conn, "a Int8, b Int8"):
        with pytest.raises(ValueError) as exc:
            await _execute(conn, f"INSERT INTO {TABLE_NAME} (a, b) VALUES", [(1,)])

    assert str(exc.value) == "Expected 2 columns, got 1"


async def test_data_more_columns_then_expected(conn):
    async with create_table(conn, "a Int8, b Int8"):
        with pytest.raises(ValueError) as exc:
            await _execute(conn, f"INSERT INTO {TABLE_NAME} (a, b) VALUES", [(1, 2, 3)])

    assert str(exc.value) == "Expected 2 columns, got 3"


async def test_data_different_rows_length(conn):
    async with create_table(conn, "a Int8, b Int8"):
        with pytest.raises(ValueError) as exc:
            await _execute(conn, f"INSERT INTO {TABLE_NAME} (a, b) VALUES", [(1, 2), (3,)])

    assert str(exc.value) == "Different rows length"


async def test_data_different_rows_length_from_dicts(conn):
    async with create_table(conn, "a Int8, b Int8"):
        with pytest.raises(KeyError):
            await _execute(
                conn,
                f"INSERT INTO {TABLE_NAME} (a, b) VALUES",
                [{"a": 1, "b": 2}, {"a": 3}],
            )


async def test_data_unsupported_row_type(conn):
    async with create_table(conn, "a Int8"):
        with pytest.raises(TypeError) as exc:
            await _execute(
                conn,
                f"INSERT INTO {TABLE_NAME} (a) VALUES",
                [1],
                types_check=True,
            )

    assert "dict, list or tuple is expected" in str(exc.value)


async def test_data_dicts_ok(conn):
    async with create_table(conn, "a Int8, b Int8"):
        await _execute(
            conn,
            f"INSERT INTO {TABLE_NAME} (a, b) VALUES",
            [{"a": 1, "b": 2}, {"a": 3, "b": 4}],
        )

        inserted = await _execute(conn, f"SELECT * FROM {TABLE_NAME}")
        assert inserted == [(1, 2), (3, 4)]


async def test_data_generator_type(conn):
    async with create_table(conn, "a Int8"):
        data = ((x,) for x in range(3))
        await _execute(conn, f"INSERT INTO {TABLE_NAME} (a) VALUES", data)

        inserted = await _execute(conn, f"SELECT * FROM {TABLE_NAME}")
        assert inserted == [(0,), (1,), (2,)]


async def test_data_dicts_mixed_with_lists(conn):
    async with create_table(conn, "a Int8"):
        with pytest.raises(TypeError) as exc:
            await _execute(
                conn,
                f"INSERT INTO {TABLE_NAME} (a) VALUES",
                [{"a": 1}, (2,)],
                types_check=True,
            )
        assert "dict is expected" in str(exc.value)

        with pytest.raises(TypeError) as exc:
            await _execute(
                conn,
                f"INSERT INTO {TABLE_NAME} (a) VALUES",
                [(1,), {"a": 2}],
                types_check=True,
            )
        assert "list or tuple is expected" in str(exc.value)


async def test_empty_insert(conn):
    async with create_table(conn, "a Int8"):
        await _execute(conn, f"INSERT INTO {TABLE_NAME} (a) VALUES", [])

        inserted = await _execute(conn, f"SELECT * FROM {TABLE_NAME}")
        assert inserted == []


async def test_insert_from_select(conn):
    async with create_table(conn, "a UInt64"):
        inserted = await _execute(
            conn,
            f"INSERT INTO {TABLE_NAME} (a) SELECT number FROM system.numbers LIMIT 5",
        )

    assert inserted == []


async def test_insert_return(conn):
    async with create_table(conn, "a Int8"):
        rv = await _execute(conn, f"INSERT INTO {TABLE_NAME} (a) VALUES", [])
        assert rv == 0

        rv = await _execute(
            conn,
            f"INSERT INTO {TABLE_NAME} (a) VALUES",
            [(x,) for x in range(5)],
        )
        assert rv == 5


async def test_insert_from_input(conn):
    async with create_table(conn, "a Int8"):
        await _execute(
            conn,
            f"INSERT INTO {TABLE_NAME} (a) SELECT a FROM input ('a Int8') FORMAT Native",
            [{"a": 1}],
            settings={"session_timezone": "UTC"},
        )

        inserted = await _execute(conn, f"SELECT * FROM {TABLE_NAME}")
        assert inserted == [(1,)]


def require_insert_returning(conn):
    if conn._connection.server_info.used_revision < 54495:
        pytest.skip("Negotiated revision does not support native INSERT RETURNING uploads")


async def test_insert_returning_reads_data_before_end_of_upload(conn, monkeypatch):
    require_insert_returning(conn)
    wire = conn._connection
    send_block, receive_data = wire.send_block, wire.receive_data
    read_result = asyncio.Event()
    uploaded = 0

    async def receive(*args, **kwargs):
        block = await receive_data(*args, **kwargs)
        if block.num_rows and block.columns_with_types == [("output", "UInt64")]:
            read_result.set()
        return block

    async def send(block, table_name=""):
        nonlocal uploaded
        await send_block(block, table_name=table_name)
        if block.num_rows:
            uploaded += 1
            if uploaded == 1:
                await asyncio.wait_for(read_result.wait(), timeout=5)

    async with create_table(conn, "x UInt64, y UInt64 DEFAULT x + 5"):
        with monkeypatch.context() as patch:
            patch.setattr(wire, "receive_data", receive)
            patch.setattr(wire, "send_block", send)
            rows, columns = await _execute(
                conn,
                f"INSERT INTO {TABLE_NAME} (x) RETURNING (SELECT y AS output) VALUES",
                [(i,) for i in range(8192)],
                with_column_types=True,
                settings={
                    "insert_block_size": 4096,
                    "min_insert_block_size_rows": 1,
                    "min_insert_block_size_bytes": 0,
                    "max_block_size": 4096,
                    "max_threads": 2,
                },
            )
        assert uploaded == 2
        assert sorted(rows) == [(i + 5,) for i in range(8192)]
        assert columns == [("output", "UInt64")]
        assert await _execute(conn, f"SELECT count() FROM {TABLE_NAME}") == [(8192,)]


async def test_insert_returning_cursor_timezone_and_zero_rows(conn):
    require_insert_returning(conn)
    async with create_table(conn, "x DateTime64(3)"):
        async with conn.cursor(cursor=DictCursor) as cursor:
            cursor.set_stream_results(True, 0)
            rows = [(datetime(2024, 1, 1, 0, 0, 0, 123000),)]
            query = (
                f"INSERT INTO {TABLE_NAME} RETURNING (SELECT toUnixTimestamp64Milli(x) AS epoch) "
                "SETTINGS session_timezone='Asia/Tokyo' VALUES"
            )
            assert await cursor.executemany(query, rows) == 1
            assert await cursor.fetchall() == [{"epoch": 1704034800123}]
            assert (
                await cursor.execute(
                    f"INSERT INTO {TABLE_NAME} RETURNING (SELECT x WHERE 0) VALUES", rows
                )
                == 0
            )
            assert cursor.description[0][:2] == ("x", "DateTime64(3)")
            assert await cursor.fetchall() == []
            assert await cursor.execute(f"INSERT INTO {TABLE_NAME} VALUES", rows) == 1
            assert cursor.description is None
            assert await cursor.execute(f"SELECT count() AS n FROM {TABLE_NAME}") == -1
            assert await cursor.fetchall() == [{"n": 3}]


@pytest.mark.parametrize(
    "suffix",
    [
        "VALUES",
        "FROM INFILE 'not-read.native' FORMAT Native",
        "SELECT x FROM input('x UInt64') FORMAT TSV\n5",
    ],
)
async def test_insert_returning_rejects_missing_rows_before_sending(conn, monkeypatch, suffix):
    require_insert_returning(conn)
    send_query = AsyncMock(side_effect=AssertionError("invalid upload must not send Query"))
    monkeypatch.setattr(conn._connection, "send_query", send_query)
    with pytest.raises(ProgrammingError, match="data"):
        await asyncio.wait_for(
            _execute(conn, f"INSERT INTO {TABLE_NAME} RETURNING (SELECT x) {suffix}"), timeout=2
        )
    send_query.assert_not_awaited()


@pytest.mark.parametrize(
    "source", ["FORMAT Native", "SELECT x FROM input('x UInt64') FORMAT Native"]
)
async def test_insert_returning_native_format_columnar(conn, source):
    require_insert_returning(conn)
    async with create_table(conn, "x UInt64"):
        query = f"INSERT INTO {TABLE_NAME} RETURNING (SELECT x + 1 AS y) {source}"
        data, columns = await _execute(conn, query, [(1, 2)], columnar=True, with_column_types=True)
        assert data == [(2, 3)]
        assert columns == [("y", "UInt64")]


@pytest.mark.parametrize("function", ["input", "`input`", '"input"'])
async def test_insert_returning_input_with_format_identifier(conn, function):
    require_insert_returning(conn)
    async with create_table(conn, "x UInt64"):
        rows = await _execute(
            conn,
            f"INSERT INTO {TABLE_NAME} RETURNING (SELECT x) "
            f"SELECT x FROM {function}('x UInt64, format UInt64') ORDER BY format DESC FORMAT Native",
            [(1, 1), (2, 0)],
        )
        assert sorted(rows) == [(1,), (2,)]


@pytest.mark.parametrize(
    ("prefix", "source"),
    [
        ("WITH 1 AS insert", "VALUES"),
        ("WITH src AS (SELECT x FROM input('x UInt64'))", "SELECT x FROM src FORMAT Native"),
    ],
)
async def test_insert_returning_with_before_insert(conn, prefix, source):
    require_insert_returning(conn)
    async with create_table(conn, "x UInt64"):
        query = f"{prefix} INSERT INTO {TABLE_NAME} RETURNING (SELECT x) {source}"
        assert await asyncio.wait_for(_execute(conn, query, [(5,)]), timeout=2) == [(5,)]
        with pytest.raises(ProgrammingError, match="needs separate data"):
            await asyncio.wait_for(_execute(conn, query), timeout=2)
        assert await _execute(conn, f"SELECT x FROM {TABLE_NAME}") == [(5,)]


@asynccontextmanager
async def protocol_revision(conn, revision):
    current = conn._connection
    wire = ProtoConnection(
        host=current.host,
        port=current.port,
        database=current.database,
        user=current.user,
        password=current.password,
        client_revision=revision,
        send_receive_timeout=5,
    )
    try:
        await wire.connect()
        assert wire.server_info.used_revision == revision
        yield wire
    finally:
        await wire.disconnect()


async def test_insert_returning_revision_boundary(conn):
    if conn._connection.server_info.revision < 54495:
        pytest.skip("Server does not support native INSERT RETURNING uploads")
    async with create_table(conn, "x UInt64"), protocol_revision(conn, 54494) as wire:
        query = f"INSERT INTO {TABLE_NAME} RETURNING (SELECT x) "
        with pytest.raises(ServerException, match="data sent separately"):
            await wire.execute(query + "VALUES", [(1,)])
        assert await wire.execute(query + "VALUES (2)") == [(2,)]
        assert await wire.execute(query + "SELECT toUInt64(3)") == [(3,)]
        assert await wire.execute(f"SELECT x FROM {TABLE_NAME} ORDER BY x") == [(2,), (3,)]
    async with create_table(conn, "x UInt64"), protocol_revision(conn, 54495) as wire:
        assert await wire.execute(query + "VALUES", [(4,)]) == [(4,)]


@pytest.mark.parametrize("revision", [54494, 54497])
async def test_insert_returning_mapping_keeps_inline_values(conn, revision):
    wire = conn._connection
    if wire.server_info.revision < revision:
        pytest.skip("Server does not support this native revision")
    async with create_table(conn, "x UInt64"), conn.cursor() as cursor:
        await wire.disconnect()
        wire.client_revision = revision
        assert (
            await cursor.execute(
                f"INSERT INTO {TABLE_NAME} RETURNING (SELECT x) VALUES (%(x)s)",
                {"x": 42},
            )
            == 1
        )
        assert wire.server_info.used_revision == revision
        assert await cursor.fetchall() == [(42,)]


async def test_insert_returning_server_error_discards_upload_connection(conn):
    require_insert_returning(conn)
    wire = conn._connection
    async with create_table(conn, "x UInt64"):
        writer = wire.writer
        with pytest.raises(ServerException, match="forced returning error"):
            await asyncio.wait_for(
                _execute(
                    conn,
                    f"INSERT INTO {TABLE_NAME} RETURNING (SELECT throwIf(x = 1, 'forced returning error')) VALUES",
                    [(1,)],
                ),
                timeout=5,
            )
        assert not wire.connected
        assert not wire.is_query_executing
        assert await _execute(conn, "SELECT 1") == [(1,)]
        assert wire.writer is not writer


async def test_insert_returning_can_cancel_after_upload(conn, monkeypatch):
    require_insert_returning(conn)
    wire = conn._connection
    arm_cancel = wire._allow_query_cancel
    armed = asyncio.Event()

    def allow_cancel(owner):
        arm_cancel(owner)
        armed.set()

    monkeypatch.setattr(wire, "_allow_query_cancel", allow_cancel)
    async with create_table(conn, "x UInt64"), conn.cursor() as cursor, conn.cursor() as idle:
        writer = wire.writer
        armed.clear()
        task = asyncio.create_task(
            cursor.execute(
                f"INSERT INTO {TABLE_NAME} RETURNING (SELECT x, sleepEachRow(0.3)) VALUES",
                [(1,), (2,), (3,)],
            )
        )

        try:
            await asyncio.wait_for(armed.wait(), timeout=5)
            assert await idle.cancel() is False
            assert await cursor.cancel() is True
            assert await cursor.cancel() is False
            await asyncio.wait_for(task, timeout=5)
        finally:
            if not task.done():
                task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        assert await cursor.cancel() is False
        assert await cursor.execute("SELECT 1") == 1
        assert await cursor.fetchall() == [(1,)]
        assert wire.writer is writer


@pytest.mark.parametrize("revision", [54492, 54493, 54494, 54497])
async def test_supported_aggregate_state_versions_and_recovery(conn, revision):
    if conn._connection.server_info.revision < revision:
        pytest.skip("Server does not support this native revision")
    async with protocol_revision(conn, revision) as wire:
        states, columns = await wire.execute(
            "SELECT countState() AS c, sumState(number) AS s, avgState(toUInt8(number)) AS a FROM numbers(3)",
            with_column_types=True,
        )
        assert states == [(3, 3, (3, 3))]
        assert columns == [
            ("c", "AggregateFunction(count)"),
            ("s", "AggregateFunction(sum, UInt64)"),
            ("a", "AggregateFunction(avg, UInt8)"),
        ]
        version = "1, " if revision >= 54493 else ""
        assert await wire.execute(
            "SELECT uniqState(number) AS u FROM numbers(3) LIMIT 0", with_column_types=True
        ) == ([], [("u", f"AggregateFunction({version}uniq, UInt64)")])
        with pytest.raises(NotImplementedError, match="only count, sum, and avg"):
            await wire.execute("SELECT uniqState(number) AS u FROM numbers(3)")
        assert not wire.connected
        assert await wire.execute("SELECT 1") == [(1,)]


async def test_profile_events(conn):
    async with create_table(conn, "x Int32"):
        await _execute(conn, f"INSERT INTO {TABLE_NAME} (x) VALUES", [{"x": 1}])


async def test_insert_tuple_ok_columnar(conn):
    async with create_table(conn, "a Int8, b Int8"):
        data = [(1, 2, 3), (4, 5, 6)]
        await _execute(
            conn,
            f"INSERT INTO {TABLE_NAME} (a, b) VALUES",
            data,
            columnar=True,
        )

        inserted = await _execute(conn, f"SELECT * FROM {TABLE_NAME}")
        assert inserted == [(1, 4), (2, 5), (3, 6)]
        inserted = await _execute(conn, f"SELECT * FROM {TABLE_NAME}", columnar=True)
        assert inserted == [(1, 2, 3), (4, 5, 6)]


async def test_insert_data_different_column_length(conn):
    async with create_table(conn, "a Int8, b Int8"):
        with pytest.raises(ValueError) as exc:
            await _execute(
                conn,
                f"INSERT INTO {TABLE_NAME} (a, b) VALUES",
                [(1, 2, 3), (4, 5)],
                columnar=True,
            )

    assert str(exc.value) == "Expected 3 rows, got 2"


async def test_columnar_data_less_columns_then_expected(conn):
    async with create_table(conn, "a Int8, b Int8"):
        with pytest.raises(ValueError) as exc:
            await _execute(
                conn,
                f"INSERT INTO {TABLE_NAME} (a, b) VALUES",
                [(1, 2)],
                columnar=True,
            )

    assert str(exc.value) == "Expected 2 columns, got 1"


async def test_columnar_data_more_columns_then_expected(conn):
    async with create_table(conn, "a Int8, b Int8"):
        with pytest.raises(ValueError) as exc:
            await _execute(
                conn,
                f"INSERT INTO {TABLE_NAME} (a, b) VALUES",
                [(1, 2), (3, 4), (5, 6)],
                columnar=True,
            )

    assert str(exc.value) == "Expected 2 columns, got 3"


async def test_columnar_data_invalid_types(conn):
    async with create_table(conn, "a Int8, b Int8"):
        with pytest.raises(TypeError) as exc:
            await _execute(
                conn,
                f"INSERT INTO {TABLE_NAME} (a, b) VALUES",
                [(1, 2), {"a": 3, "b": 4}],
                types_check=True,
                columnar=True,
            )
        assert "list or tuple is expected" in str(exc.value)

        with pytest.raises(TypeError) as exc:
            await _execute(
                conn,
                f"INSERT INTO {TABLE_NAME} (a, b) VALUES",
                [(1, 2), 3],
                types_check=True,
                columnar=True,
            )
        assert "list or tuple is expected" in str(exc.value)

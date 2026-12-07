import asyncio
import datetime
import inspect
from unittest.mock import AsyncMock, Mock

import pytest

import asynch
from asynch import Connection
from asynch.cursors import Cursor, DictCursor
from asynch.errors import (
    DatabaseError,
    DataError,
    Error,
    IntegrityError,
    InterfaceError,
    InternalError,
    NotSupportedError,
    OperationalError,
    ProgrammingError,
    ServerException,
)
from asynch.errors import (
    Warning as AsynchWarning,
)
from asynch.proto.block import RowOrientedBlock
from asynch.proto.protocol import ClientPacket, ServerPacket

pytestmark = pytest.mark.no_clickhouse


async def _fake_connect(self):
    self._opened = True


def test_module_exposes_dbapi_metadata():
    assert asynch.apilevel == "2.0"
    assert asynch.threadsafety == 1
    assert asynch.paramstyle == "pyformat"
    assert inspect.iscoroutinefunction(asynch.connect)


@pytest.mark.asyncio
async def test_module_connect_returns_opened_connection(monkeypatch):
    monkeypatch.setattr(Connection, "connect", _fake_connect)

    conn = await asynch.connect(host="example.com", port=9440)

    assert isinstance(conn, Connection)
    assert conn.opened is True
    assert conn.host == "example.com"
    assert conn.port == 9440


def test_module_exposes_dbapi_exceptions():
    assert issubclass(AsynchWarning, Exception)
    assert issubclass(Error, Exception)
    assert issubclass(InterfaceError, Error)
    assert issubclass(DatabaseError, Error)
    assert issubclass(DataError, DatabaseError)
    assert issubclass(OperationalError, DatabaseError)
    assert issubclass(IntegrityError, DatabaseError)
    assert issubclass(InternalError, DatabaseError)
    assert issubclass(ProgrammingError, DatabaseError)
    assert issubclass(NotSupportedError, DatabaseError)
    assert issubclass(ServerException, DatabaseError)


def test_type_constructors():
    ticks = datetime.datetime(2024, 1, 2, 3, 4, 5).timestamp()

    assert asynch.Date(2024, 1, 2) == datetime.date(2024, 1, 2)
    assert asynch.Time(3, 4, 5) == datetime.time(3, 4, 5)
    assert asynch.Timestamp(2024, 1, 2, 3, 4, 5) == datetime.datetime(2024, 1, 2, 3, 4, 5)
    assert asynch.DateFromTicks(ticks) == datetime.date(2024, 1, 2)
    assert asynch.TimeFromTicks(ticks) == datetime.time(3, 4, 5)
    assert asynch.TimestampFromTicks(ticks) == datetime.datetime(2024, 1, 2, 3, 4, 5)
    assert asynch.Binary(bytearray(b"abc")) == b"abc"
    assert asynch.Binary("abc") == b"abc"


def test_type_objects_compare_to_clickhouse_type_codes():
    assert asynch.STRING == "String"
    assert asynch.STRING == "LowCardinality(String)"
    assert asynch.BINARY == "FixedString"
    assert asynch.BINARY == "FixedString(16)"
    assert asynch.NUMBER == "UInt32"
    assert asynch.NUMBER == "Nullable(UInt32)"
    assert asynch.NUMBER == "Float64"
    assert asynch.NUMBER == "Decimal(10, 2)"
    assert asynch.DATETIME == "DateTime"
    assert asynch.DATETIME == "DateTime64(3, 'UTC')"
    assert asynch.ROWID != "UInt64"


@pytest.mark.asyncio
async def test_commit_is_noop_for_non_transactional_backend():
    conn = Connection()

    assert await conn.commit() is None


@pytest.mark.asyncio
async def test_dialect_lazy_execute_close_releases_transport_inv_s3_d1():
    conn = Connection()
    writer = Mock()
    writer.close = AsyncMock()

    async def execute(*args, **kwargs):
        conn._connection.connected = True
        conn._connection.reader = Mock()
        conn._connection.writer = writer
        return [], []

    conn._connection.execute = AsyncMock(side_effect=execute)
    cursor = conn.cursor()

    await cursor.execute("SELECT 1")
    await conn.close()

    assert conn.opened is False
    assert conn._connection.reader is None
    assert conn._connection.writer is None
    writer.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_dialect_lazy_execute_terminate_releases_transport_inv_s8_d1():
    conn = Connection()
    transport = Mock()
    writer = Mock(writer=Mock(transport=transport))

    async def execute(*args, **kwargs):
        conn._connection.connected = True
        conn._connection.reader = Mock()
        conn._connection.writer = writer
        return [], []

    conn._connection.execute = AsyncMock(side_effect=execute)
    cursor = conn.cursor()

    await cursor.execute("SELECT 1")
    conn.terminate()

    assert conn.opened is False
    assert conn._connection.reader is None
    assert conn._connection.writer is None
    transport.abort.assert_called_once()


@pytest.mark.asyncio
async def test_cursor_description_and_rowcount_for_empty_result_set():
    cursor = Cursor()

    cursor._begin_query()
    await cursor._process_response(([], [("x", "UInt32")]))
    cursor._end_query()

    assert cursor.description == [
        ("x", "UInt32", None, None, None, None, True),
    ]
    assert cursor.rowcount == 0
    assert await cursor.fetchall() == []


@pytest.mark.asyncio
async def test_cursor_no_result_set_response_has_no_description_and_cannot_fetch():
    cursor = Cursor()

    cursor._begin_query()
    await cursor._process_response(([], []))
    cursor._end_query()

    assert cursor.description is None
    assert cursor.columns_with_types is None
    assert cursor.rowcount == -1
    with pytest.raises(ProgrammingError):
        await cursor.fetchall()


@pytest.mark.asyncio
async def test_cursor_insert_count_has_no_description_and_cannot_fetch():
    cursor = Cursor()

    cursor._begin_query()
    await cursor._process_response(3)
    cursor._end_query()

    assert cursor.description is None
    assert cursor.rowcount == 3
    with pytest.raises(ProgrammingError):
        await cursor.fetchone()


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["execute", "executemany"])
@pytest.mark.parametrize("stream", [False, True])
async def test_cursor_consumes_buffered_insert_returning(method, stream):
    conn = Connection()
    cursor = conn.cursor(cursor=DictCursor)
    cursor.set_stream_results(stream, 17)
    wire = conn._connection
    execute = AsyncMock(return_value=([(5,)], [("result", "UInt16")]))
    if stream:
        wire.execute_iter = execute
    else:
        wire.execute = execute

    assert await getattr(cursor, method)("INSERT INTO t RETURNING (SELECT 5) VALUES", [(1,)]) == 1
    assert execute.await_args.kwargs["with_column_types"] is True
    assert cursor.description[0][:2] == ("result", "UInt16")
    assert await cursor.fetchone() == {"result": 5}
    assert await cursor.fetchall() == []
    assert cursor._stream_results is stream
    assert cursor._max_row_buffer == 17


@pytest.mark.asyncio
async def test_dict_cursor_no_result_set_raises_programming_error():
    cursor = DictCursor()

    cursor._begin_query()
    await cursor._process_response(None)
    cursor._end_query()

    assert cursor.description is None
    with pytest.raises(ProgrammingError):
        await cursor.fetchall()


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["execute", "executemany"])
async def test_cancelled_cursor_operation_leaves_cursor_reusable(method):
    conn = Connection()
    conn._connection.execute = AsyncMock(side_effect=asyncio.CancelledError)
    cursor = conn.cursor()

    with pytest.raises(asyncio.CancelledError):
        await getattr(cursor, method)("SELECT 1")

    assert cursor.status == "finished"


@pytest.mark.asyncio
@pytest.mark.parametrize("stream", [False, True])
@pytest.mark.parametrize("cancel_from", ["connection", "cursor"])
async def test_cancel_keeps_the_query_task_as_sole_reader(stream, cancel_from):
    conn = Connection()
    cursor = conn.cursor()
    cursor.set_stream_results(stream, 0)
    other_cursor = conn.cursor()
    wire = conn._connection
    wire.connected = True
    wire._loop = asyncio.get_running_loop()
    wire.ping = AsyncMock(return_value=True)
    wire.writer = Mock(write_varint=AsyncMock(), flush=AsyncMock(), close=AsyncMock())
    wire.send_query = AsyncMock()
    wire.send_external_tables = AsyncMock()
    wire.reader = Mock()
    columns = [("x", "UInt8")]
    wire.receive_data = AsyncMock(
        side_effect=[RowOrientedBlock(columns), RowOrientedBlock(columns, [(7,)])]
    )
    reading = asyncio.Event()
    release = asyncio.Event()
    reads = []
    packets = iter([ServerPacket.DATA, ServerPacket.DATA, ServerPacket.END_OF_STREAM])

    async def read_varint():
        packet = next(packets)
        if wire.receive_data.await_count == 1:
            reading.set()
            await release.wait()
        return packet

    wire.reader.read_varint = read_varint
    receive_packet = wire.receive_packet

    async def track_reader(**kwargs):
        reads.append(asyncio.current_task())
        return await receive_packet(**kwargs)

    wire.receive_packet = track_reader

    async def consume():
        await cursor.execute("SELECT 7")
        return await cursor.fetchall()

    assert await conn.cancel() is False
    assert await cursor.cancel() is False
    task = asyncio.create_task(consume())
    try:
        await asyncio.wait_for(reading.wait(), timeout=2)
        assert await other_cursor.cancel() is False
        wire.writer.write_varint.assert_not_awaited()
        status, rows = cursor.status, cursor._rows
        sender = conn if cancel_from == "connection" else cursor
        assert await sender.cancel() is True
        assert await cursor.cancel() is False
        assert cursor.status == status
        assert cursor._rows is rows
        assert reads == [task, task]
    finally:
        release.set()
        assert await asyncio.wait_for(task, timeout=2) == [(7,)]

    wire.writer.write_varint.assert_awaited_once_with(ClientPacket.CANCEL)
    wire.writer.flush.assert_awaited_once()
    assert reads == [task, task, task]
    assert await conn.cancel() is False
    assert await cursor.cancel() is False

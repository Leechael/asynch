import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from asynch.errors import ErrorCode, ServerException
from asynch.proto import constants
from asynch.proto.block import RowOrientedBlock
from asynch.proto.connection import Connection
from asynch.proto.progress import Progress
from asynch.proto.protocol import ServerPacket
from asynch.proto.result import QueryInfo
from asynch.proto.streams.block import BlockReader, BlockWriter
from asynch.proto.streams.buffered import BufferedReader, BufferedWriter

pytestmark = pytest.mark.no_clickhouse

PROFILE_COLUMNS = [
    ("value", "Int64"),
    ("thread_id", "UInt64"),
    ("name", "String"),
    ("type", "Enum8('increment' = 1, 'gauge' = 2, 'other' = 3)"),
]


async def _progress_reader(*values: int) -> BufferedReader:
    writer = BufferedWriter()
    for value in values:
        await writer.write_varint(value)

    stream = asyncio.StreamReader()
    stream.feed_data(bytes(writer.buffer))
    stream.feed_eof()
    return BufferedReader(stream)


@pytest.mark.asyncio
async def test_progress_reads_revision_54468_fields():
    progress = Progress(await _progress_reader(1, 2, 3, 4, 5, 6, 7))

    await progress.read(constants.CLIENT_REVISION)

    assert progress.rows == 1
    assert progress.bytes == 2
    assert progress.total_rows == 3
    assert progress.total_bytes == 4
    assert progress.written_rows == 5
    assert progress.written_bytes == 6
    assert progress.elapsed_ns == 7


async def _load_result_packets(conn, *packets, keep_open=False):
    writer = BufferedWriter()
    block_writer = BlockWriter(conn.reader, writer, conn.context)
    for packet_type, payload in packets:
        await writer.write_varint(packet_type)
        if packet_type == ServerPacket.PROGRESS:
            for value in payload:
                await writer.write_varint(value)
        elif packet_type == ServerPacket.EXCEPTION:
            await writer.write_int32(payload)
            await writer.write_str("DB::Exception")
            await writer.write_str("invalid query")
            await writer.write_str("")
            await writer.write_uint8(0)  # No nested exception.
        else:
            await writer.write_str("")  # Empty external table name.
            await block_writer.write(payload)
    if not keep_open:
        await writer.write_varint(ServerPacket.END_OF_STREAM)

    stream = asyncio.StreamReader()
    stream.feed_data(bytes(writer.buffer))
    if not keep_open:
        stream.feed_eof()
    conn.reader = BufferedReader(stream)
    conn.block_reader = BlockReader(conn.reader, writer, conn.context)


def _result_connection():
    conn = Connection(metrics=False)
    conn.server_info = conn.context.server_info = SimpleNamespace(
        used_revision=constants.CLIENT_REVISION
    )
    conn.make_query_settings({})
    conn.force_connect = AsyncMock()
    conn.send_query = AsyncMock()
    conn.send_external_tables = AsyncMock()
    return conn


@pytest.mark.asyncio
@pytest.mark.parametrize("result_mode", ["ordinary", "streaming", "progress"])
@pytest.mark.parametrize("malformed", [False, True], ids=["valid", "malformed"])
async def test_profile_events_result_demux(result_mode, malformed):
    conn = _result_connection()
    invalid = (ServerPacket.PROFILE_EVENTS, RowOrientedBlock([("name", "String")], [("bad",)]))
    await _load_result_packets(
        conn,
        (
            ServerPacket.PROFILE_EVENTS,
            RowOrientedBlock(
                PROFILE_COLUMNS,
                [
                    (4, 0, "SelectedRows", "increment"),
                    (14, 17, "SelectedRows", "increment"),
                    (-3, 0, "MemoryTracking", "gauge"),
                    (99, 0, "FutureEvent", "other"),
                ],
            ),
        ),
        (ServerPacket.PROGRESS, (2, 16, 2, 16, 0, 0, 1)),
        (ServerPacket.DATA, RowOrientedBlock([("number", "UInt64")], [(1,), (2,)])),
        *([invalid] if malformed else []),
        (
            ServerPacket.PROFILE_EVENTS,
            RowOrientedBlock(
                PROFILE_COLUMNS,
                [
                    (6, 0, "SelectedRows", "increment"),
                    (-5, 0, "MemoryTracking", "gauge"),
                    (-2, 0, "MemoryTracking", "gauge"),
                    (999, 3, "MemoryTracking", "gauge"),
                ],
            ),
        ),
    )
    if result_mode == "ordinary":
        rows = await conn.execute("SELECT number")
    elif result_mode == "streaming":
        result = await conn.execute_iter("SELECT number")
        rows = [row async for row in result]
    else:
        result = await conn.execute_with_progress("SELECT number")
        assert [progress async for progress in result] == [(2, 2)]
        rows = await result.get_result()

    assert rows == [(1,), (2,)]
    assert conn.last_query.progress.rows == 2
    expected = None if malformed else {"SelectedRows": 10, "MemoryTracking": -2}
    assert conn.last_query.profile_events == expected
    assert conn.last_query.client_timings is None
    conn.send_query.assert_awaited_once()

    previous_query = conn.last_query
    await _load_result_packets(conn)
    assert await conn.execute("SELECT 1 WHERE 0") == []
    assert conn.last_query.profile_events == {}
    assert previous_query.profile_events == expected


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["execute", "execute_iter", "execute_with_progress"])
@pytest.mark.parametrize("terminal", [True, False], ids=["terminal", "non_terminal"])
async def test_profile_events_retained_on_terminal_wire_error(method, terminal):
    conn = _result_connection()
    conn.connected = True
    conn.is_query_executing = True
    conn.writer = BufferedWriter(Mock(is_closing=Mock(return_value=False)))
    conn.disconnect = AsyncMock()
    await _load_result_packets(
        conn,
        (
            ServerPacket.PROFILE_EVENTS,
            RowOrientedBlock(PROFILE_COLUMNS, [(8, 0, "SelectedRows", "increment")]),
        ),
        (ServerPacket.EXCEPTION, ErrorCode.BAD_ARGUMENTS),
        keep_open=terminal,
    )

    with pytest.raises(ServerException, match="invalid query") as exc_info:
        result = await getattr(conn, method)("SELECT 1")
        if method != "execute":
            _ = [item async for item in result]

    assert conn._is_reusable_query_error(exc_info.value) is terminal
    if terminal:
        assert conn.last_query.profile_events == {"SelectedRows": 8}
        conn.disconnect.assert_not_awaited()
    else:
        assert conn.last_query is None
        conn.disconnect.assert_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["execute", "execute_iter", "execute_with_progress"])
@pytest.mark.parametrize("malformed", [False, True], ids=["empty", "malformed"])
async def test_profile_events_reset_on_terminal_wire_error_without_valid_events(method, malformed):
    conn = _result_connection()
    conn.connected = True
    conn.is_query_executing = True
    conn.writer = BufferedWriter(Mock(is_closing=Mock(return_value=False)))
    conn.disconnect = AsyncMock()
    packets = []
    if malformed:
        packets.append(
            (ServerPacket.PROFILE_EVENTS, RowOrientedBlock([("name", "String")], [("bad",)]))
        )
    packets.append((ServerPacket.EXCEPTION, ErrorCode.BAD_ARGUMENTS))
    await _load_result_packets(conn, *packets, keep_open=True)

    with pytest.raises(ServerException, match="invalid query") as exc_info:
        result = await getattr(conn, method)("SELECT 1")
        if method != "execute":
            _ = [item async for item in result]

    assert conn._is_reusable_query_error(exc_info.value) is True
    assert conn.last_query is None
    conn.disconnect.assert_not_awaited()


@pytest.mark.parametrize(
    "malformed_row",
    [
        None,
        ("3", 0, "SelectedRows", "increment"),
        (10, "0", "SelectedRows", "increment"),
        (20, 0, None, "increment"),
        (30, 0),
    ],
    ids=["unreadable-block", "noninteger-value", "noninteger-thread", "missing-name", "short-row"],
)
def test_profile_events_discard_unreliable_totals(malformed_row):
    query = QueryInfo(None)
    valid = RowOrientedBlock(PROFILE_COLUMNS, [(2, 0, "SelectedRows", "increment")])
    query.store_profile_events(valid)
    assert query.profile_events == {"SelectedRows": 2}

    unreadable = Mock(columns_with_types=PROFILE_COLUMNS)
    if malformed_row is None:
        unreadable.get_rows.side_effect = RuntimeError("unreadable block")
    else:
        unreadable.get_rows.return_value = [malformed_row]
    query.store_profile_events(unreadable)
    assert query.profile_events is None

    query.store_profile_events(valid)
    assert query.profile_events is None


def test_profile_events_ignore_empty_zero_column_blocks():
    query = QueryInfo(None)
    query.store_profile_events(RowOrientedBlock([], []))
    assert query.profile_events == {}

    first = RowOrientedBlock(PROFILE_COLUMNS, [(2, 0, "SelectedRows", "increment")])
    second = RowOrientedBlock(PROFILE_COLUMNS, [(3, 0, "SelectedRows", "increment")])
    query.store_profile_events(first)
    query.store_profile_events(RowOrientedBlock([], []))
    query.store_profile_events(second)

    assert query.profile_events == {"SelectedRows": 5}

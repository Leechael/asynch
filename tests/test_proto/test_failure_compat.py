import asyncio
import builtins
import importlib.util
import ssl
import struct
from unittest.mock import AsyncMock, Mock

import pytest

from asynch.errors import (
    ChecksumDoesntMatchError,
    PartiallyConsumedQueryError,
    SocketTimeoutError,
)
from asynch.proto.compression import import_cityhash
from asynch.proto.compression.lz4 import Compressor as LZ4Compressor
from asynch.proto.connection import Connection as ProtoConnection
from asynch.proto.context import ExecuteContext
from asynch.proto.protocol import ClientPacket, CompressionMethodByte, ServerPacket
from asynch.proto.streams.buffered import (
    BufferedReader,
    BufferedWriter,
    CompressedBufferedReader,
)

pytestmark = pytest.mark.no_clickhouse


async def test_force_connect_probes_before_starting_query():
    conn = ProtoConnection()
    conn.connected = True
    # A live connection always records its creating loop; keep the synthetic
    # state on the new invariant so force_connect probes instead of reconnecting.
    conn._loop = asyncio.get_running_loop()

    async def ping():
        assert conn.is_query_executing is False
        return True

    conn.ping = AsyncMock(side_effect=ping)

    await conn.force_connect()

    assert conn.is_query_executing is True


@pytest.mark.parametrize("connected", [False, True])
async def test_force_connect_applies_query_settings_before_connect(connected):
    conn = ProtoConnection()
    conn.connected = connected
    conn.ping = AsyncMock(return_value=False)

    async def connect():
        assert conn.context.client_settings["quota_key"] == "query-quota"
        conn.connected = True

    conn.connect = AsyncMock(side_effect=connect)

    await conn.force_connect({"quota_key": "query-quota"})

    conn.connect.assert_awaited_once()


async def test_concurrent_execute_does_not_overwrite_reserved_query_settings():
    conn = ProtoConnection()
    connect_started = asyncio.Event()
    finish_connect = asyncio.Event()

    async def connect():
        connect_started.set()
        await finish_connect.wait()
        conn.connected = True

    conn.connect = connect

    async def reserve_first_query():
        context = ExecuteContext(conn, "SELECT 1", {"max_threads": 1})
        await context.__aenter__()
        return conn.context.settings

    async def reject_second_query():
        await connect_started.wait()
        context = ExecuteContext(conn, "SELECT 2", {"max_threads": 2})
        finish_connect.set()
        with pytest.raises(PartiallyConsumedQueryError):
            await context.__aenter__()

    first_query_settings, _ = await asyncio.gather(reserve_first_query(), reject_second_query())

    assert first_query_settings["max_threads"] == 1


async def test_send_cancel_writes_cancel_packet():
    conn = ProtoConnection()
    conn.writer = BufferedWriter()

    await conn.send_cancel()

    assert conn.writer.buffer == bytes([ClientPacket.CANCEL])


async def test_cancelled_packet_generator_disconnects_connection():
    conn = ProtoConnection()
    conn.receive_packet = AsyncMock(side_effect=asyncio.CancelledError)
    conn.disconnect = AsyncMock()
    conn.terminate = Mock()

    generator = conn.packet_generator()
    with pytest.raises(asyncio.CancelledError):
        await generator.__anext__()

    conn.terminate.assert_called_once()
    conn.disconnect.assert_not_awaited()


async def test_receive_packet_honors_send_receive_timeout():
    conn = ProtoConnection(send_receive_timeout=0.001)

    async def never_returns():
        await asyncio.sleep(1)

    conn._receive_packet_impl = never_returns

    with pytest.raises(SocketTimeoutError) as exc_info:
        await conn._receive_packet()

    assert isinstance(exc_info.value.__cause__, asyncio.TimeoutError)


async def test_receive_packet_timeout_aborts_transport_without_waiting_for_close():
    conn = ProtoConnection(send_receive_timeout=0.001)
    conn.connected = True
    stream = Mock(wait_closed=AsyncMock())
    conn.writer = BufferedWriter(stream)

    async def never_returns():
        await asyncio.sleep(1)

    conn._receive_packet_impl = never_returns

    with pytest.raises(SocketTimeoutError) as exc_info:
        await conn._receive_packet()

    assert isinstance(exc_info.value.__cause__, asyncio.TimeoutError)
    assert conn.connected is False
    assert conn.writer is None
    stream.transport.abort.assert_called_once()
    stream.wait_closed.assert_not_awaited()


@pytest.mark.parametrize(
    "close_error",
    [OSError("transport closed"), ssl.SSLError("TLS shutdown failed")],
)
async def test_disconnect_swallows_non_timeout_oserror_and_aborts(close_error):
    conn = ProtoConnection()
    conn.connected = True
    stream = Mock()
    conn.writer = Mock(writer=stream, close=AsyncMock(side_effect=close_error))

    await conn.disconnect()

    assert conn.connected is False
    assert conn.writer is None
    stream.transport.abort.assert_called_once()


async def test_disconnect_timeout_aborts_and_reraises_timeout():
    conn = ProtoConnection()
    conn.connected = True
    stream = Mock()

    async def stall():
        await asyncio.Event().wait()

    conn.writer = Mock(writer=stream, close=AsyncMock(side_effect=stall))

    with pytest.raises(asyncio.TimeoutError):
        await conn.disconnect(timeout=0.01)

    assert conn.connected is False
    assert conn.writer is None
    stream.transport.abort.assert_called_once()


@pytest.mark.parametrize("buffer_size", [1, 65536])
async def test_query_drain_honors_send_receive_timeout(monkeypatch, buffer_size):
    conn = ProtoConnection(send_receive_timeout=0.01, buffer_size=buffer_size)
    stream = Mock(drain=AsyncMock(), wait_closed=AsyncMock())
    stream.get_extra_info.return_value = None
    monkeypatch.setattr(asyncio, "open_connection", AsyncMock(return_value=(Mock(), stream)))

    async def receive_hello():
        conn.server_info = Mock(used_revision=0)

    conn.receive_hello = receive_hello
    await conn.connect()
    conn.ping = AsyncMock(return_value=True)

    async def stall():
        await asyncio.Event().wait()

    stream.drain.side_effect = stall
    with pytest.raises(SocketTimeoutError) as exc_info:
        await asyncio.wait_for(conn.execute("SELECT 1"), timeout=0.5)

    assert isinstance(exc_info.value.__cause__, asyncio.TimeoutError)
    assert conn.connected is False
    assert conn.is_query_executing is False
    assert conn.writer is None
    stream.transport.abort.assert_called_once()
    stream.wait_closed.assert_not_awaited()


async def test_cancelled_query_drain_aborts_without_waiting_for_close():
    conn = ProtoConnection()
    conn.connected = True
    conn._loop = asyncio.get_running_loop()
    conn.ping = AsyncMock(return_value=True)
    conn.server_info = Mock(used_revision=0)
    draining = asyncio.Event()

    async def stall():
        draining.set()
        await asyncio.Event().wait()

    stream = Mock(drain=AsyncMock(side_effect=stall), wait_closed=AsyncMock())
    conn.writer = BufferedWriter(stream)
    query = asyncio.create_task(conn.execute("SELECT 1"))
    await asyncio.wait_for(draining.wait(), timeout=1)

    query.cancel()
    with pytest.raises(asyncio.CancelledError):
        await query

    assert not conn.connected and not conn.is_query_executing
    assert conn.writer is None
    stream.transport.abort.assert_called_once()
    stream.wait_closed.assert_not_awaited()


async def test_hello_drain_timeout_aborts_before_connect_failover(monkeypatch):
    conn = ProtoConnection(alt_hosts="backup", send_receive_timeout=0.01)

    async def stall():
        await asyncio.Event().wait()

    primary = Mock(drain=AsyncMock(side_effect=stall), wait_closed=AsyncMock())
    backup = Mock(drain=AsyncMock())
    primary.get_extra_info.return_value = backup.get_extra_info.return_value = None
    monkeypatch.setattr(
        asyncio, "open_connection", AsyncMock(side_effect=[(Mock(), primary), (Mock(), backup)])
    )

    async def receive_hello():
        conn.server_info = Mock(used_revision=0)

    conn.receive_hello = receive_hello
    await asyncio.wait_for(conn.connect(), timeout=0.5)

    assert conn.connected and conn.host == "backup"
    assert conn.writer.writer is backup
    primary.transport.abort.assert_called_once()
    primary.wait_closed.assert_not_awaited()


@pytest.mark.parametrize("sync_request_timeout,send_receive_timeout", [(0.01, 1), (1, 0.01)])
async def test_ping_write_honors_both_timeouts(sync_request_timeout, send_receive_timeout):
    conn = ProtoConnection(
        sync_request_timeout=sync_request_timeout, send_receive_timeout=send_receive_timeout
    )
    conn.connected = True
    conn.reader = Mock(read_varint=AsyncMock())
    conn.reader.reader.at_eof.return_value = False

    async def stall():
        await asyncio.Event().wait()

    stream = Mock(drain=AsyncMock(side_effect=stall), wait_closed=AsyncMock(side_effect=stall))
    conn.writer = BufferedWriter(stream, timeout=send_receive_timeout)
    reader = conn.reader

    assert await asyncio.wait_for(conn.ping(), timeout=0.5) is False

    assert conn.connected is False
    stream.write.assert_called_once_with(bytes([ClientPacket.PING]))
    stream.transport.abort.assert_called_once()
    stream.wait_closed.assert_not_awaited()
    reader.read_varint.assert_not_awaited()


async def test_ping_honors_sync_request_timeout():
    conn = ProtoConnection(sync_request_timeout=0.001)
    conn.connected = True
    conn.reader = Mock()
    conn.reader.reader.at_eof.return_value = False

    async def never_returns():
        await asyncio.sleep(1)

    conn.reader.read_varint = never_returns
    conn.writer = Mock()
    conn.writer.write_varint = AsyncMock()
    conn.writer.flush = AsyncMock()
    conn.writer.close = AsyncMock()

    assert await conn.ping() is False
    assert conn.connected is False


async def test_ping_timeout_covers_progress_payload():
    conn = ProtoConnection(sync_request_timeout=0.001)
    conn.connected = True
    conn.reader = Mock()
    conn.reader.reader.at_eof.return_value = False
    conn.reader.read_varint = AsyncMock(return_value=ServerPacket.PROGRESS)

    async def never_returns():
        await asyncio.sleep(1)

    conn.receive_progress = never_returns
    conn.writer = Mock()
    conn.writer.write_varint = AsyncMock()
    conn.writer.flush = AsyncMock()
    conn.writer.close = AsyncMock()

    assert await conn.ping() is False
    assert conn.connected is False


async def _compressed_frame(data: bytes) -> bytearray:
    compressor_writer = BufferedWriter()
    await compressor_writer.write_bytes(data)
    compressor = LZ4Compressor(compressor_writer)
    payload = bytearray([CompressionMethodByte.LZ4])
    payload.extend(await compressor.get_compressed_data(extra_header_size=1))

    frame = BufferedWriter()
    await frame.write_uint128(import_cityhash()(payload))
    await frame.write_bytes(payload)
    return frame.buffer


async def test_corrupt_compressed_checksum_is_rejected():
    frame = await _compressed_frame(b"checksum-protected payload")
    frame[0] ^= 0xFF
    stream = asyncio.StreamReader()
    stream.feed_data(frame)
    stream.feed_eof()
    raw_reader = BufferedReader(stream)
    reader = CompressedBufferedReader(raw_reader, stream)

    with pytest.raises(ChecksumDoesntMatchError):
        await reader.read_bytes(1)


async def test_truncated_fixed_width_value_is_rejected():
    stream = asyncio.StreamReader()
    stream.feed_data(b"\x01\x02")
    stream.feed_eof()
    reader = BufferedReader(stream)

    with pytest.raises(struct.error):
        await reader.read_uint64()


def test_cityhash_dependency_contract(monkeypatch):
    expected = __import__("os").environ.get("ASYNCH_EXPECT_CITYHASH", "1") == "1"
    if expected:
        assert callable(import_cityhash())
        return

    assert importlib.util.find_spec("clickhouse_cityhash") is None

    real_import = builtins.__import__

    def import_without_cityhash(name, *args, **kwargs):
        if name.startswith("clickhouse_cityhash"):
            raise ModuleNotFoundError(name)
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", import_without_cityhash)
    with pytest.raises(ImportError, match="install clickhouse-cityhash"):
        import_cityhash()

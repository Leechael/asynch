import asyncio
import os
from uuid import uuid4

import pytest

from asynch.connection import Connection
from asynch.errors import SocketTimeoutError
from asynch.proto import constants
from asynch.proto.protocol import ServerPacket
from tests.test_upstream.columns._helpers import execute

pytestmark = pytest.mark.asyncio

_BASELINE_CLIENT_REVISION = 54483


def _connection_kwargs(config, **kwargs):
    return {
        "host": config.host,
        "port": config.port,
        "database": config.database,
        "user": config.user,
        "password": config.password,
        "settings": config.settings.copy(),
        **kwargs,
    }


async def _type_families(conn):
    rows = await execute(conn, "SELECT name FROM system.data_type_families")
    return {row[0] for row in rows}


async def test_matrix_negotiates_expected_protocol_revision(config):
    expected = os.environ.get("ASYNCH_EXPECT_SERVER_REVISION")
    minimum = os.environ.get("ASYNCH_MIN_SERVER_REVISION")
    client_revision = os.environ.get("ASYNCH_CLIENT_REVISION")
    if not any((expected, minimum, client_revision)):
        pytest.skip("compatibility matrix contract is only enabled by CI")

    # Use the suite DSN so the lower-revision cells also verify their actual override.
    requested = int(client_revision) if client_revision else constants.CLIENT_REVISION
    attempts = [(requested, {})]
    if expected and int(expected) > _BASELINE_CLIENT_REVISION:
        # Keep the explicit baseline fallback checked when the default client cap moves.
        attempts.append((_BASELINE_CLIENT_REVISION, {"client_revision": _BASELINE_CLIENT_REVISION}))

    for requested, override in attempts:
        async with Connection(dsn=config.dsn, **override) as conn:
            assert await conn.ping() is None
            assert await execute(conn, "SELECT 1") == [(1,)]
            server_info = conn._connection.server_info

        # The hello advertises the TCP protocol revision, not ClickHouse VERSION_REVISION.
        server_tcp_revision = server_info.revision
        if expected:
            assert server_tcp_revision == int(expected)
        if minimum:
            assert server_tcp_revision >= int(minimum)
        assert server_info.used_revision == min(server_tcp_revision, requested)


def _require_tcp_revision(conn, revision):
    info = conn._connection.server_info
    if info.revision < revision:
        pytest.skip(f"server TCP revision {info.revision} does not support {revision}")
    assert info.used_revision == revision


@pytest.mark.parametrize("revision", [54485, 54486, 54488, 54491])
async def test_client_info_tcp_revision_roundtrip(config, monkeypatch, revision):
    monkeypatch.setattr(constants, "CLIENT_REVISION", revision)
    async with Connection(dsn=config.dsn, client_revision=revision, send_receive_timeout=5) as conn:
        _require_tcp_revision(conn, revision)
        assert await execute(conn, "SELECT 1") == [(1,)]
        table = f"protocol_gate_{uuid4().hex}"
        await execute(conn, f"CREATE TEMPORARY TABLE {table} (value UInt64)")
        assert (
            await execute(
                conn, f"INSERT INTO {table} VALUES", [(7,), (8,)], settings={"async_insert": 0}
            )
            == 2
        )
        assert await execute(conn, f"SELECT value FROM {table} ORDER BY value") == [(7,), (8,)]


@pytest.mark.parametrize("revision", [54483, 54484])
async def test_async_insert_progress_tcp_revision(config, monkeypatch, revision):
    monkeypatch.setattr(constants, "CLIENT_REVISION", revision)
    async with Connection(dsn=config.dsn, client_revision=revision, send_receive_timeout=5) as conn:
        # The below-gate case also needs a server that can exercise the new behavior.
        if conn._connection.server_info.revision < 54484:
            pytest.skip("server does not support async INSERT Progress")
        _require_tcp_revision(conn, revision)
        table = f"test.protocol_async_insert_{uuid4().hex}"
        await execute(conn, f"CREATE TABLE {table} (value UInt64) ENGINE=MergeTree ORDER BY value")
        try:
            proto = conn._connection
            reader = proto.reader
            packets = []
            receive = proto._receive_packet_impl

            async def record_packet():
                packet = await receive()
                packets.append(packet.type)
                return packet

            with monkeypatch.context() as packet_spy:
                packet_spy.setattr(proto, "_receive_packet_impl", record_packet)
                assert (
                    await execute(
                        conn,
                        f"INSERT INTO {table} VALUES",
                        [(7,), (8,)],
                        settings={
                            "async_insert": 1,
                            "wait_for_async_insert": 1,
                            "async_insert_use_adaptive_busy_timeout": 0,
                            "async_insert_busy_timeout_ms": 20,
                            "send_profile_events": 1,
                        },
                    )
                    == 2
                )

            assert packets[-1] == ServerPacket.END_OF_STREAM
            assert ServerPacket.PROFILE_EVENTS in packets[:-1]
            if revision == 54484:
                assert ServerPacket.PROGRESS in packets
                assert (
                    ServerPacket.PROFILE_EVENTS
                    in packets[packets.index(ServerPacket.PROGRESS) + 1 :]
                )
                assert conn.last_query.progress.elapsed_ns > 0
            else:
                assert ServerPacket.PROGRESS not in packets
                assert conn.last_query.progress.elapsed_ns == 0
            assert await execute(conn, f"SELECT value FROM {table} ORDER BY value") == [(7,), (8,)]
            assert proto.reader is reader  # No reconnect after draining the insert response.
        finally:
            await execute(conn, f"DROP TABLE IF EXISTS {table}")


@pytest.mark.latest_clickhouse
async def test_latest_server_exposes_revision_bound_type_families(conn):
    required = os.environ.get("ASYNCH_REQUIRED_TYPE_FAMILIES")
    if not required:
        pytest.skip("latest-server type contract is only enabled by CI")

    available = await _type_families(conn)
    required_families = set(required.split(","))

    assert required_families <= available


async def test_cancelled_query_disconnects_and_reconnects(config):
    async with Connection(**_connection_kwargs(config)) as conn:
        task = asyncio.create_task(execute(conn, "SELECT sleepEachRow(0.05) FROM numbers(20)"))
        await asyncio.sleep(0.1)
        task.cancel()

        with pytest.raises(asyncio.CancelledError):
            await task

        assert not conn._connection.connected
        assert await execute(conn, "SELECT 1") == [(1,)]


async def test_receive_timeout_disconnects_and_reconnects(config):
    async with Connection(**_connection_kwargs(config, send_receive_timeout=0.05)) as conn:
        with pytest.raises(SocketTimeoutError) as exc_info:
            await execute(conn, "SELECT sleep(1)")

        assert isinstance(exc_info.value.__cause__, asyncio.TimeoutError)
        assert not conn._connection.connected
        assert await execute(conn, "SELECT 1") == [(1,)]


async def test_alt_hosts_fails_over_to_live_server(config):
    async with Connection(
        **_connection_kwargs(
            config,
            port=1,
            alt_hosts=f"{config.host}:{config.port}",
            connect_timeout=0.2,
        )
    ) as conn:
        assert await execute(conn, "SELECT 1") == [(1,)]
        assert conn._connection.port == config.port


@pytest.mark.no_clickhouse
async def test_real_tls_handshake():
    dsn = os.environ.get("CLICKHOUSE_TLS_DSN")
    if not dsn:
        pytest.skip("TLS smoke is only enabled by the dedicated CI job")

    async with Connection(dsn=dsn, compression="lz4") as conn:
        assert await conn.ping() is None
        async with conn.cursor() as cursor:
            assert await cursor.execute("SELECT 1") == 1

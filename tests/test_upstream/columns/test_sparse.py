from contextlib import asynccontextmanager
from datetime import date
from uuid import uuid4

import pytest

from asynch.connection import Connection
from asynch.proto import constants
from asynch.proto.columns.base import Column, SerializationKind
from tests.test_upstream.columns._helpers import TABLE_NAME, execute

pytestmark = pytest.mark.asyncio


@asynccontextmanager
async def create_sparse_table(conn, columns):
    await execute(conn, f"DROP TABLE IF EXISTS {TABLE_NAME}")
    await execute(
        conn,
        f"""
        CREATE TABLE {TABLE_NAME} ({columns})
        ENGINE = MergeTree
        ORDER BY tuple()
        SETTINGS ratio_of_defaults_for_sparse_serialization = 0.5
        """,
    )
    try:
        yield TABLE_NAME
    finally:
        await execute(conn, f"DROP TABLE IF EXISTS {TABLE_NAME}")


async def test_int_all_defaults(conn):
    for data in [[(0,), (0,), (0,)], [(0,)]]:
        async with create_sparse_table(conn, "a Int32") as table:
            await execute(conn, f"INSERT INTO {table} (a) VALUES", data)

            inserted = await execute(conn, f"SELECT * FROM {table}")

        assert inserted == data


async def test_int_borders_cases(conn):
    data = [(1,), (0,), (0,), (1,), (0,), (0,), (1,)]

    async with create_sparse_table(conn, "a Int32") as table:
        await execute(conn, f"INSERT INTO {table} (a) VALUES", data)

        inserted = await execute(conn, f"SELECT * FROM {table}")

    assert inserted == data


async def test_int_default_last(conn):
    data = [(1,), (0,), (0,)]

    async with create_sparse_table(conn, "a Int32") as table:
        await execute(conn, f"INSERT INTO {table} (a) VALUES", data)

        inserted = await execute(conn, f"SELECT * FROM {table}")

    assert inserted == data


async def test_sparse_tuples(conn):
    data = [
        (1, (1, (1, 0))),
        (0, (0, (0, 0))),
        (0, (0, (0, 0))),
    ]

    async with create_sparse_table(conn, "a Int32, b Tuple(Int32, Tuple(Int32, Int32))") as table:
        await execute(conn, f"INSERT INTO {table} VALUES", data)

        inserted = await execute(conn, f"SELECT * FROM {table}")

    assert inserted == data


async def test_sparse_dates(conn):
    data = [(date(1970, 1, 1),), (date(1970, 1, 1),)]

    async with create_sparse_table(conn, "a Date32") as table:
        await execute(conn, f"INSERT INTO {table} VALUES", data)

        inserted = await execute(conn, f"SELECT * FROM {table}")

    assert inserted == data


async def test_sparse_nullable_roundtrip(conn):
    data = [(None,), (None,), (7,), (None,), (None,)]

    async with create_sparse_table(conn, "a Nullable(Int32)") as table:
        await execute(conn, f"INSERT INTO {table} VALUES", data)

        inserted = await execute(conn, f"SELECT * FROM {table}")

    assert inserted == data


_REPLICATED = constants.DBMS_MIN_REVISION_WITH_REPLICATED_SERIALIZATION
_NULLABLE_SPARSE = constants.DBMS_MIN_REVISION_WITH_NULLABLE_SPARSE_SERIALIZATION
_STRING_SIZE_STREAM = constants.DBMS_MIN_REVISION_WITH_STRING_WITH_SIZE_STREAM_SERIALIZATION


@asynccontextmanager
async def _native_connection(config, revision, server_minimum):
    async with Connection(dsn=config.dsn, client_revision=revision) as conn:
        await execute(conn, "SELECT 1")
        info = conn._connection.server_info
        if info.revision < server_minimum:
            pytest.skip(f"Requires native server revision {server_minimum}")
        assert info.used_revision == revision
        yield conn


def _observe_native_kinds(monkeypatch):
    seen = []
    original = Column.read_serialization_kinds

    async def record(column):
        await original(column)
        seen.append((column.ch_type, column.nullable, column.serialization_kinds))

    monkeypatch.setattr(Column, "read_serialization_kinds", record)
    return seen


@pytest.mark.parametrize("revision", [_REPLICATED - 1, _REPLICATED, _STRING_SIZE_STREAM])
async def test_native_replicated_result(config, revision, monkeypatch):
    async with _native_connection(config, revision, max(revision, _REPLICATED)) as conn:
        setting_exists = await execute(
            conn,
            """
            SELECT count() FROM system.settings WHERE name = 'enable_lazy_columns_replication'
        """,
        )
        if setting_exists == [(0,)]:
            pytest.skip("Server has no lazy column replication setting")

        seen = _observe_native_kinds(monkeypatch)
        data = await execute(
            conn,
            """
            SELECT wide, arrayJoin([3, 5, 7]) AS tail
            FROM (SELECT repeat(toString(number), 16) AS wide FROM numbers(2))
            SETTINGS enable_lazy_columns_replication = 1, max_threads = 1
        """,
        )
        assert data == [(str(i) * 16, tail) for i in range(2) for tail in (3, 5, 7)]
        assert (("String", False, (SerializationKind.REPLICATED,)) in seen) == (
            revision >= _REPLICATED
        )
        seen.clear()
        assert await execute(conn, "SELECT 'next' AS wide") == [("next",)]
        assert not seen


@pytest.mark.parametrize("revision", [_NULLABLE_SPARSE - 1, _NULLABLE_SPARSE, _STRING_SIZE_STREAM])
async def test_native_nullable_sparse_result(config, revision, monkeypatch):
    async with _native_connection(config, revision, max(revision, _NULLABLE_SPARSE)) as conn:
        table = f"native_nullable_sparse_{uuid4().hex}"
        settings = await execute(
            conn,
            """
            SELECT count() FROM system.merge_tree_settings
            WHERE name IN ('nullable_serialization_version', 'serialization_info_version')
        """,
        )
        if settings != [(2,)]:
            pytest.skip("Server has no nullable sparse storage settings")

        await execute(
            conn,
            f"""
            CREATE TABLE {table} (
                n Nullable(UInt8), t Tuple(Nullable(UInt8), UInt8),
                wide Nullable(String), empty Nullable(UInt8), tail UInt8
            ) ENGINE = MergeTree ORDER BY ()
            SETTINGS min_bytes_for_wide_part = 0,
                     ratio_of_defaults_for_sparse_serialization = 0.1,
                     serialization_info_version = 'with_types',
                     nullable_serialization_version = 'allow_sparse'
        """,
        )
        try:
            values = [(None, None), (0, "wide_string_value"), (None, None), (7, ""), (None, None)]
            rows = [(n, (n, i), wide, None, i) for i, (n, wide) in enumerate(values, 11)]
            await execute(conn, f"INSERT INTO {table} VALUES", rows)
            columns = await execute(
                conn,
                f"""
                SELECT column FROM system.parts_columns
                WHERE table = '{table}' AND active AND serialization_kind = 'Sparse'
            """,
            )
            assert {"n", "wide", "empty"} <= {name for (name,) in columns}
            seen = _observe_native_kinds(monkeypatch)
            assert await execute(conn, f"SELECT n, t, wide, empty, tail FROM {table}") == rows
            # Below the gate only the Tuple child keeps its Sparse kind.
            nullable_uint8 = ("UInt8", True, (SerializationKind.SPARSE,))
            assert seen.count(nullable_uint8) == (1 if revision < _NULLABLE_SPARSE else 3)

            # From 54483 this retains Sparse inside Replicated, unlike the 54482 payload.
            setting_exists = await execute(
                conn,
                """
                SELECT count() FROM system.settings WHERE name = 'enable_lazy_columns_replication'
            """,
            )
            if setting_exists != [(0,)]:
                seen.clear()
                assert await execute(
                    conn,
                    f"""
                    SELECT wide, arrayJoin([3, 5, 7]) AS tail FROM {table}
                    SETTINGS enable_lazy_columns_replication = 1, max_threads = 1
                """,
                ) == [(wide, tail) for _n, wide in values for tail in (3, 5, 7)]
                kinds = (SerializationKind.REPLICATED,)
                if revision >= _NULLABLE_SPARSE:
                    kinds = (SerializationKind.SPARSE, *kinds)
                assert ("String", True, kinds) in seen
            seen.clear()
            assert await execute(conn, "SELECT CAST(0 AS Nullable(UInt8)) AS n") == [(0,)]
            assert not seen
        finally:
            await execute(conn, f"DROP TABLE {table} SYNC")

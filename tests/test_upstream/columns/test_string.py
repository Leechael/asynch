from uuid import uuid4

import pytest

from asynch.connection import Connection
from asynch.errors import TypeMismatchError
from asynch.proto import constants
from tests.test_upstream.columns._helpers import create_table, execute

pytestmark = pytest.mark.asyncio


_STRING_SIZE_REVISION = constants.DBMS_MIN_REVISION_WITH_STRING_WITH_SIZE_STREAM_SERIALIZATION


@pytest.mark.parametrize("revision", [_STRING_SIZE_REVISION - 1, _STRING_SIZE_REVISION])
@pytest.mark.parametrize("compression", [False, "lz4", "zstd"])
async def test_native_string_size_stream_against_server(config, monkeypatch, revision, compression):
    async with Connection(
        dsn=config.dsn,
        client_revision=revision,
        compression=compression,
        compress_block_size=64,
        send_receive_timeout=5,
    ) as conn:
        info = conn._connection.server_info
        if info.revision < _STRING_SIZE_REVISION:
            pytest.skip("requires a server that can send Native String size streams")
        assert info.used_revision == revision
        table = f"native_strings_{uuid4().hex}"
        await execute(
            conn,
            f"""CREATE TEMPORARY TABLE {table} (
                row UInt8, s String, fs FixedString(3), n Nullable(String),
                a Array(String), m Map(String, String), t Tuple(String, UInt8),
                lc LowCardinality(Nullable(String)),
                v Variant(String, UInt8), d Dynamic, j JSON
            ) ENGINE=Memory""",
        )
        values = [b"", b"\xff\x00" + b"x" * 300, "é\0".encode()]
        for i, raw in enumerate(values):
            # Server interprets SQL and builds the first set of rows, not the Python Native writer.
            await execute(
                conn,
                f"""INSERT INTO {table} SELECT {i}, unhex('{raw.hex()}'),
                    toFixedString('x', 3), if({i} = 1, NULL, 'text'),
                    if({i} = 0, [], ['abc', '']), map('k', 'value'), tuple('field', toUInt8(7)),
                    if({i} = 1, NULL, 'dict'), CAST('variant', 'Variant(String, UInt8)'),
                    CAST('dynamic', 'Dynamic'), CAST('{{"a":"json"}}', 'JSON')""",
            )
        expected = [
            (
                i,
                raw,
                b"x\0\0",
                None if i == 1 else b"text",
                [b"abc", b""] if i else [],
                {b"k": b"value"},
                (b"field", 7),
                None if i == 1 else b"dict",
                b"variant",
                b"dynamic",
                {"a": b"json"},
            )
            for i, raw in enumerate(values)
        ]
        assert (
            await execute(
                conn,
                f"SELECT * FROM {table} ORDER BY row",
                settings={"strings_as_bytes": True, "max_block_size": 1},
            )
            == expected
        )
        assert (
            await execute(
                conn,
                f"SELECT j, toUInt8(7) FROM {table} ORDER BY row",
                settings={"output_format_native_write_json_as_string": 1},
            )
            == [({"a": "json"}, 7)] * 3
        )

        # Send actual Native INSERT blocks, then validate them with SQL transforms whose
        # query result is numeric (not decoded by the String codec being tested).
        native = [
            (*row[:8], ("String", row[8]), ("String", row[9]), {"a": "json"}) for row in expected
        ]
        assert (
            await execute(
                conn,
                f"INSERT INTO {table} VALUES",
                native,
                settings={"strings_as_bytes": True, "insert_block_size": 2},
            )
            == 3
        )
        assert await execute(
            conn,
            f"""SELECT row, length(s), reinterpretAsUInt8(left(s, 1)),
                s = arrayElement(['', unhex('{values[1].hex()}'), unhex('{values[2].hex()}')], row+1),
                fs = toFixedString('x', 3), coalesce(n, '') = if(row = 1, '', 'text'),
                a = if(row = 0, [], ['abc', '']), m = map('k', 'value'),
                t = tuple('field', toUInt8(7)), coalesce(lc, '') = if(row = 1, '', 'dict'),
                variantElement(v, 'String') = 'variant', dynamicElement(d, 'String') = 'dynamic',
                JSONExtractString(toJSONString(j), 'a') = 'json'
                FROM {table} ORDER BY row""",
        ) == [
            (i, len(raw), raw[0] if raw else 0, *([True] * 10))
            for i, raw in enumerate(values)
            for _ in range(2)
        ]

        # A SharedVariant changes only its outer String stream, and JSON's shared-data
        # map keeps both its old framing and its existing opaque-value fallback.
        assert await execute(
            conn,
            """SELECT CAST(CAST('ab', 'Dynamic(max_types=0)'), 'Dynamic') AS d,
                isDynamicElementInSharedData(d),
                CAST('{"a":"ab"}', 'JSON(max_dynamic_paths=0)'), toUInt8(7)""",
        ) == [(b"\x15\x02ab", True, {"a": "\x15\x02ab"}, 7)]
        assert await execute(
            conn,
            """SELECT CAST('{"a":"ab"}', 'JSON(a String)'), toUInt8(7)""",
            settings={"output_format_native_write_json_as_string": 1},
        ) == [({"a": "ab"}, 7)]

        proto = conn._connection
        logs = []
        with monkeypatch.context() as patch:
            patch.setattr(proto, "log_block", lambda block: logs.extend(block.get_rows()))
            assert await execute(
                conn,
                "SELECT sum(number) FROM numbers(100)",
                settings={"send_logs_level": "trace", "send_profile_events": 1},
                query_id="native-string-size-stream-logs",
            ) == [(4950,)]
        assert any("native-string-size-stream-logs" in row for row in logs)
        assert proto.last_query.profile_events
        assert await execute(conn, "SELECT 'next', toUInt8(42)") == [("next", 42)]


async def test_unicode(conn):
    data = [("яндекс",)]

    async with create_table(conn, "a String") as table:
        await execute(conn, f"INSERT INTO {table} (a) VALUES", data)

        inserted = await execute(conn, f"SELECT * FROM {table}")

    assert inserted == data


async def test_non_utf(conn):
    data = [("яндекс".encode("koi8-r"),)]

    async with create_table(conn, "a String") as table:
        await execute(conn, f"INSERT INTO {table} (a) VALUES", data)

        inserted = await execute(conn, f"SELECT * FROM {table}")

    assert inserted == data


async def test_null_byte_in_the_middle(conn):
    data = [("a\x00b",)]

    async with create_table(conn, "a String") as table:
        await execute(conn, f"INSERT INTO {table} (a) VALUES", data)

        inserted = await execute(conn, f"SELECT * FROM {table}")

    assert inserted == data


async def test_nullable(conn):
    data = [(None,), ("test",), (None,), ("nullable",)]

    async with create_table(conn, "a Nullable(String)") as table:
        await execute(conn, f"INSERT INTO {table} (a) VALUES", data)

        inserted = await execute(conn, f"SELECT * FROM {table}")

    assert inserted == data


async def test_buffer_reader(conn):
    data = [("a" * 300,)] * 300

    async with create_table(conn, "a String") as table:
        await execute(conn, f"INSERT INTO {table} (a) VALUES", data)

        inserted = await execute(conn, f"SELECT * FROM {table}")

    assert inserted == data


async def test_compressed_client(config):
    async with Connection(dsn=config.dsn, compression=True) as conn:
        data = [("a" * 300,)]

        async with create_table(conn, "a String") as table:
            await execute(conn, f"INSERT INTO {table} (a) VALUES", data)

            inserted = await execute(conn, f"SELECT * FROM {table}")

    assert inserted == data


async def test_custom_encoding(conn):
    settings = {"strings_encoding": "cp1251"}
    data = [("яндекс",), ("test",)]

    async with create_table(conn, "a String") as table:
        await execute(conn, f"INSERT INTO {table} (a) VALUES", data, settings=settings)

        inserted = await execute(conn, f"SELECT * FROM {table}", settings=settings)

    assert inserted == data
    assert isinstance(inserted[0][0], str)
    assert isinstance(inserted[1][0], str)


async def test_not_supported_types(conn):
    datas = [[(bytearray(b"asd"),)], [(123,)]]

    async with create_table(conn, "a String") as table:
        for data in datas:
            with pytest.raises(TypeMismatchError) as exc:
                await execute(
                    conn,
                    f"INSERT INTO {table} (a) VALUES",
                    data,
                    types_check=True,
                )
            assert 'for column "a"' in str(exc.value)

            with pytest.raises(AttributeError):
                await execute(conn, f"INSERT INTO {table} (a) VALUES", data)


async def test_bytes_not_decoded(conn):
    data = [
        (bytes("яндекс".encode("cp1251")),),
        (bytes("test".encode("cp1251")),),
    ]

    async with create_table(conn, "a String") as table:
        await execute(conn, f"INSERT INTO {table} (a) VALUES", data)

        inserted = await execute(
            conn,
            f"SELECT * FROM {table}",
            settings={"strings_as_bytes": True},
        )

    assert inserted == data
    assert isinstance(inserted[0][0], bytes)
    assert isinstance(inserted[1][0], bytes)


async def test_bytes_nullable(conn):
    data = [(None,), (b"test",), (None,), (b"nullable",)]

    async with create_table(conn, "a Nullable(String)") as table:
        await execute(conn, f"INSERT INTO {table} (a) VALUES", data)

        inserted = await execute(
            conn,
            f"SELECT * FROM {table}",
            settings={"strings_as_bytes": True},
        )

    assert inserted == data


async def test_bytes_not_supported_types(conn):
    datas = [[("asd",)], [(bytearray(b"asd"),)], [(123,)]]

    async with create_table(conn, "a String") as table:
        for data in datas:
            with pytest.raises(TypeMismatchError) as exc:
                await execute(
                    conn,
                    f"INSERT INTO {table} (a) VALUES",
                    data,
                    types_check=True,
                    settings={"strings_as_bytes": True},
                )
            assert 'for column "a"' in str(exc.value)

            with pytest.raises(ValueError) as exc:
                await execute(
                    conn,
                    f"INSERT INTO {table} (a) VALUES",
                    data,
                    settings={"strings_as_bytes": True},
                )
            assert "bytes object expected" in str(exc.value)

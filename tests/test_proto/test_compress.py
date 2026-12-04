import struct
from asyncio import StreamReader

import pytest

from asynch.connection import Connection
from asynch.proto.compression import get_compressor_cls, get_decompressor_cls
from asynch.proto.context import Context
from asynch.proto.streams.buffered import BufferedReader, BufferedWriter
from asynch.proto.streams.compressed import CompressedBlockReader, CompressedBlockWriter


@pytest.mark.asyncio
async def test_compress_lz4(config):
    async with Connection(dsn=config.dsn, compression=True) as conn_lz4:
        async with conn_lz4.cursor() as cursor:
            ret = await cursor.execute("SELECT 1")
            assert ret == 1


@pytest.mark.asyncio
async def test_compress_lz4hc(config):
    async with Connection(dsn=config.dsn, compression="lz4hc") as conn_lz4hc:
        async with conn_lz4hc.cursor() as cursor:
            ret = await cursor.execute("SELECT 1")
            assert ret == 1


@pytest.mark.asyncio
async def test_compress_zstd(config):
    async with Connection(dsn=config.dsn, compression="zstd") as conn_zstd:
        async with conn_zstd.cursor() as cursor:
            ret = await cursor.execute("SELECT 1")
            assert ret == 1


@pytest.mark.no_clickhouse
@pytest.mark.parametrize("compression", ["lz4", "lz4hc", "zstd"])
@pytest.mark.parametrize(
    ("data_size", "expected_frame_sizes"),
    [(2561, [1024, 1024, 513]), (2048, [1024, 1024]), (0, [0])],
)
async def test_compressed_block_frames(compression, data_size, expected_frame_sizes):
    data = (bytes(range(256)) * 11)[:data_size]
    raw_writer = BufferedWriter()
    compressor = get_compressor_cls(compression)(BufferedWriter())
    block_writer = CompressedBlockWriter(None, raw_writer, Context(), compressor, 1024, 512)
    for offset in range(0, len(data), 300):
        await block_writer.writer.write_bytes(data[offset : offset + 300])
    await block_writer.finalize()

    wire = raw_writer.buffer
    frame_sizes = []
    offset = 0
    while offset < len(wire):
        # The checksum is 16 bytes; the compressed size includes the method and both sizes.
        assert wire[offset + 16] == compressor.method_byte
        compressed_size, uncompressed_size = struct.unpack_from("<II", wire, offset + 17)
        frame_sizes.append(uncompressed_size)
        offset += 16 + compressed_size
    assert offset == len(wire)
    assert frame_sizes == expected_frame_sizes

    stream = StreamReader()
    stream.feed_data(wire)
    stream.feed_eof()
    raw_reader = BufferedReader(stream, buffer_max_size=7)
    block_reader = CompressedBlockReader(raw_reader, BufferedWriter(), Context(), 512)
    if data:
        assert await block_reader.reader.read_bytes(len(data)) == data
    else:
        with pytest.raises(EOFError, match="Unexpected EOF while reading bytes"):
            await block_reader.reader.read_bytes(1)


@pytest.mark.no_clickhouse
async def test_get_compressed_data_with_explicit_data_preserves_writer_buffer():
    compressor = get_compressor_cls("lz4")(BufferedWriter())
    pending = bytearray(b"pending-buffer-bytes")
    await compressor.writer.write_bytes(pending)

    frame = await compressor.get_compressed_data(1, data=bytearray(b"hello"))

    assert isinstance(frame, bytearray)
    compressed_size, uncompressed_size = struct.unpack_from("<II", frame, 0)
    assert uncompressed_size == len(b"hello")
    assert compressed_size == 1 + len(frame)
    decompressor = get_decompressor_cls(compressor.method_byte)(
        BufferedReader(StreamReader()), BufferedWriter()
    )
    assert decompressor.decompress_data(bytes(frame[8:]), uncompressed_size) == b"hello"
    assert compressor.writer.buffer == pending


@pytest.mark.no_clickhouse
@pytest.mark.parametrize("compress_block_size", [0, -1, False, True])
def test_compressed_block_writer_rejects_invalid_block_size(compress_block_size):
    compressor = get_compressor_cls("lz4")(BufferedWriter())
    with pytest.raises(ValueError, match="compress_block_size must be positive"):
        CompressedBlockWriter(
            None, BufferedWriter(), Context(), compressor, compress_block_size, 512
        )

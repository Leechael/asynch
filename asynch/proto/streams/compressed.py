from asynch.proto.compression import BaseCompressor, import_cityhash
from asynch.proto.context import Context
from asynch.proto.streams.block import BlockReader, BlockWriter
from asynch.proto.streams.buffered import (
    BufferedReader,
    BufferedWriter,
    CompressedBufferedReader,
    CompressedBufferedWriter,
)


class CompressedBlockWriter(BlockWriter):
    def __init__(
        self,
        reader: BufferedReader,
        writer: BufferedWriter,
        context: Context,
        compressor: BaseCompressor,
        compress_block_size: int,
        buffer_size: int,
    ):
        if isinstance(compress_block_size, bool) or compress_block_size <= 0:
            raise ValueError("compress_block_size must be positive")
        self.compressor = compressor
        self.compress_block_size = compress_block_size
        self.raw_writer = writer
        self.writer = CompressedBufferedWriter(compressor, writer.writer, buffer_size)
        super().__init__(reader, self.writer, context)

    async def finalize(self):
        CityHash128 = import_cityhash()
        await self.writer.flush()

        data = self.compressor.take_buffer()
        block_size = self.compress_block_size
        # Split before compression, and preserve one frame for empty input.
        for offset in range(0, len(data) or 1, block_size):
            compressed = await self.get_compressed(data[offset : offset + block_size])
            await self.raw_writer.write_uint128(CityHash128(compressed))
            await self.raw_writer.write_bytes(compressed)

        await self.raw_writer.flush()

    async def get_compressed(self, data: bytearray):
        writer = BufferedWriter()

        if self.compressor.method_byte is not None:
            await writer.write_uint8(self.compressor.method_byte)
            extra_header_size = 1  # method
        else:
            extra_header_size = 0

        payload = await self.compressor.get_compressed_data(extra_header_size, data=data)
        await writer.write_bytes(payload)

        return writer.buffer


class CompressedBlockReader(BlockReader):
    def __init__(
        self,
        reader: BufferedReader,
        writer: BufferedWriter,
        context,
        buffer_size: int,
    ):
        self.raw_reader = reader
        self.reader = CompressedBufferedReader(self.raw_reader, reader.reader, buffer_size)
        super().__init__(self.reader, writer, context)

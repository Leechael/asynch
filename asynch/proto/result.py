import logging
from collections.abc import AsyncGenerator
from typing import Optional

from asynch.proto.block import BaseBlock, BlockStreamProfileInfo
from asynch.proto.progress import Progress
from asynch.proto.streams.buffered import BufferedReader

logger = logging.getLogger(__name__)


class ClientTimings:
    def __init__(self):
        self.network_wait = 0.0
        self.decode = 0.0
        self.decompress = 0.0
        self.max_block_decode = 0.0
        self.ttfb = 0.0
        self.blocks = 0
        self.rows = 0
        self.bytes_compressed = 0
        self.bytes_raw = 0


class QueryResult:
    """
    Stores query result from multiple blocks.
    """

    def __init__(
        self,
        reader: BufferedReader,
        packet_generator: AsyncGenerator,
        with_column_types=False,
        columnar=False,
    ):
        self.reader = reader
        self.packet_generator = packet_generator
        self.with_column_types = with_column_types

        self.data = []
        self.columns_with_types = []
        self.columnar = columnar

    def store(self, packet):
        block = getattr(packet, "block", None)
        if block is None:
            return

        # Header block contains no rows. Pick columns from it.
        if block.num_rows:
            if self.columnar:
                columns = block.get_columns()
                if self.data:
                    # Extend corresponding column.
                    for i, column in enumerate(columns):
                        self.data[i].extend(column)
                else:
                    # Cast tuples to lists for further extending.
                    # Concatenating tuples produce new tuple. It's slow.
                    self.data = [list(c) for c in columns]
            else:
                self.data.extend(block.get_rows())

        elif not self.columns_with_types:
            self.columns_with_types = block.columns_with_types

    async def get_result(self):
        """
        :return: stored query result.
        """

        async for packet in self.packet_generator:
            self.store(packet)

        data = self.data
        if self.columnar:
            data = [tuple(c) for c in self.data]

        if self.with_column_types:
            return data, self.columns_with_types
        else:
            return data


class ProgressQueryResult(QueryResult):
    """
    Stores query result and progress information from multiple blocks.
    Provides iteration over query progress.
    """

    def __init__(
        self, reader: BufferedReader, packet_generator, with_column_types=False, columnar=False
    ):
        super().__init__(reader, packet_generator, with_column_types, columnar)
        self.progress_totals = Progress(self.reader)

    def __iter__(self):
        return self

    def __aiter__(self):
        return self

    def __next__(self):
        while True:
            packet = next(self.packet_generator)
            progress_packet = getattr(packet, "progress", None)
            if progress_packet:
                self.progress_totals.increment(progress_packet)
                return self.progress_totals.rows, self.progress_totals.total_rows
            else:
                self.store(packet)

    async def __anext__(self):
        while True:
            try:
                packet = await self.packet_generator.__anext__()
            except StopAsyncIteration:
                raise StopAsyncIteration

            progress_packet = getattr(packet, "progress", None)
            if progress_packet:
                self.progress_totals.increment(progress_packet)
                return self.progress_totals.rows, self.progress_totals.total_rows

            self.store(packet)

    async def get_result(self):
        # Read all progress packets.
        async for _ in self:
            pass

        return await super().get_result()


class IterQueryResult:
    """
    Provides iteration over returned data by chunks (streaming by chunks).
    """

    def __init__(self, packet_generator, with_column_types=False):
        self.packet_generator = packet_generator
        self.with_column_types = with_column_types
        self._columns_with_types = []

        self.data = []
        self.first_block = True
        self.EOF = False

    def __iter__(self):
        return self

    def __aiter__(self):
        return self

    async def _get_next_(self, include_column_types=True):
        packet = await self.packet_generator.__anext__()
        block = getattr(packet, "block", None)
        if block is None:
            return None

        if self.first_block and self.with_column_types:
            self.first_block = False
            self._columns_with_types = block.columns_with_types
            rows = list(block.get_rows())
            if include_column_types:
                return [self._columns_with_types] + rows
            return rows
        else:
            return block.get_rows()

    async def next(self, default=[]):
        if self.EOF:
            raise StopAsyncIteration

        if not self.data:
            rows = await self._get_next_()
            if rows is None:
                # The end of stream
                self.EOF = True
            elif rows:
                self.data += rows

            return await self.next()

        else:
            return self.data.pop(0)

    async def get_columns_with_types(self):
        if self._columns_with_types:
            return self._columns_with_types

        if self.first_block and self.with_column_types:
            self.data += await self._get_next_(include_column_types=False)
            return self._columns_with_types
        else:
            return []

    # For Python 3.
    __next__ = next
    __anext__ = next


class QueryInfo:
    def __init__(
        self,
        reader: BufferedReader,
        client_timings: Optional[ClientTimings] = None,
    ):
        self.profile_info = BlockStreamProfileInfo(reader)
        self.profile_events: Optional[dict[str, int]] = {}
        self.progress = Progress(reader)
        self.elapsed = 0
        self.client_timings = client_timings

    def store_profile(self, profile_info):
        self.profile_info = profile_info

    def store_profile_events(self, block: BaseBlock):
        if self.profile_events is None:
            return
        try:
            self._merge_profile_events(block, self.profile_events)
        except (AttributeError, LookupError, RuntimeError, TypeError, ValueError) as exc:
            # The block was decoded, but reporting partial totals would be misleading.
            self.profile_events = None
            logger.warning("Cannot aggregate server profile events: %s", exc)

    @staticmethod
    def _merge_profile_events(block: BaseBlock, events: dict[str, int]):
        schema = block.columns_with_types
        if not schema and block.num_rows == 0:
            return
        columns = {name: i for i, (name, _) in enumerate(schema)}
        if len(columns) != len(schema):
            raise ValueError("Duplicate profile event columns")

        thread_index = columns["thread_id"]
        name_index = columns["name"]
        kind_index = columns["type"]
        value_index = columns["value"]
        for row in block.get_rows():
            if not isinstance(row, (tuple, list)) or len(row) != len(schema):
                raise ValueError("Invalid profile event row")
            thread_id = row[thread_index]
            if type(thread_id) is not int:
                raise ValueError("Invalid profile event thread_id")
            if thread_id != 0:
                continue

            kind = row[kind_index]
            if not isinstance(kind, str):
                raise ValueError("Invalid profile event type")
            if kind not in ("increment", "gauge"):
                continue

            name, value = row[name_index], row[value_index]
            if not isinstance(name, str) or not name or type(value) is not int:
                raise ValueError("Invalid profile event name or value")
            if kind == "increment":
                events[name] = events.get(name, 0) + value
            else:
                events[name] = max(events.get(name, value), value)

    def store_progress(self, progress):
        if self.progress:
            self.progress.increment(progress)
        else:
            self.progress = progress

    def store_elapsed(self, elapsed):
        self.elapsed = elapsed

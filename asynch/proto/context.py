import asyncio
from typing import TYPE_CHECKING, Optional

from asynch.errors import PartiallyConsumedQueryError, SocketTimeoutError
from asynch.proto.result import ClientTimings, QueryInfo

if TYPE_CHECKING:
    from asynch.proto.connection import Connection
    from asynch.proto.cs import ServerInfo


class Context:
    def __init__(self):
        self._server_info: Optional["ServerInfo"] = None
        self._settings = {}
        self._client_settings = {}

    @property
    def server_info(self):
        return self._server_info

    @server_info.setter
    def server_info(self, value):
        self._server_info = value

    @property
    def settings(self):
        return self._settings.copy()

    @settings.setter
    def settings(self, value):
        self._settings = value.copy()

    @property
    def client_settings(self):
        return self._client_settings.copy()

    @client_settings.setter
    def client_settings(self, value):
        self._client_settings = value.copy()


class ExecuteContext:
    def __init__(self, connection: "Connection", query, settings):
        self._query = query
        self._settings = settings
        self._connection = connection

    async def __aenter__(self):
        try:
            await self._connection.force_connect(self._settings)
            client_timings = ClientTimings() if self._connection.metrics_enabled else None
            self._connection.last_query = QueryInfo(
                self._connection.reader,
                client_timings=client_timings,
            )
            self._connection._query_for_database_tracking = self._query
        except PartiallyConsumedQueryError:
            raise
        except (asyncio.CancelledError, SocketTimeoutError):
            self._connection.terminate()
            raise
        except (Exception, KeyboardInterrupt):
            await self._connection.disconnect()
            raise

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        if exc_type:
            if issubclass(exc_type, (Exception, asyncio.CancelledError, KeyboardInterrupt)):
                if self._connection._is_reusable_query_error(exc_val):
                    last_query = self._connection.last_query
                    if last_query is None or not last_query.profile_events:
                        self._connection.reset_last_query()
                    return
                self._connection.reset_last_query()
                if issubclass(exc_type, (asyncio.CancelledError, SocketTimeoutError)):
                    # A stalled or interrupted write may have left bytes in the transport.
                    self._connection.terminate()
                else:
                    await self._connection.disconnect()
                raise exc_val

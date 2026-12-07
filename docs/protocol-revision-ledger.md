# ClickHouse Native Protocol Revision Ledger

This ledger tracks native protocol revisions after the previous `asynch`
baseline (`54468`) through the default client revision (`54497`). The reader
follows the per-column kinds that the server actually sends.

## Supported Native TCP Protocol Versions

`asynch` advertises `54497` by default and negotiates the lower of the client
and server TCP revisions. `client_revision` can lower the client revision but
cannot raise it past `54497`. These are native TCP protocol revisions, not
ClickHouse build revisions (`VERSION_REVISION`).

The table lists the ClickHouse image tags covered by [PR CI](../.github/workflows/ci.yml)
and [nightly CI](../.github/workflows/compat-nightly.yml), not a minimum
supported server version or a guarantee that every feature works at every
revision.

| ClickHouse image tag | Server TCP revision | Negotiated by default | CI coverage |
| --- | ---: | ---: | --- |
| `22.6` | `54455` | `54455` | Nightly |
| `22.8` | `54460` | `54460` | Nightly |
| `24.3` | `54467` | `54467` | PR |
| `24.8` | `54469` | `54469` | Nightly |
| `25.3` | `54476` | `54476` | PR |
| `26.3.77.6` (LTS) | `54484` | `54484` | PR |
| `26.8.57.3` (LTS) | `54492` | `54492` | PR |
| `26.11.12.3` (stable) | `54497` | `54497` | PR |
| `latest` (rolling) | Varies; CI requires at least `54483` | `min(server revision, 54497)` | PR and nightly |

PR CI also exercises explicit `54468` and `54476` overrides against `latest`
and `54483` against the three pinned 26.x servers. Native String size streams
require a negotiated revision of `54492` or newer, and `INSERT … RETURNING`
with separately uploaded Native blocks requires `54495` or newer.

## Revision Details

Primary sources:

- `repos/ClickHouse/src/Core/ProtocolDefines.h`
- `repos/ClickHouse/src/Core/Protocol.h`
- `repos/ClickHouse/src/Client/Connection.cpp`
- `repos/ClickHouse/src/Server/TCPHandler.cpp`
- `repos/ClickHouse/src/Interpreters/ClientInfo.cpp`
- `repos/ClickHouse/src/Core/BlockInfo.h`
- `repos/ClickHouse/src/Core/BlockInfo.cpp`

| Revision | Upstream symbol | Wire impact | Direction | `asynch` status | Required coverage |
| --- | --- | --- | --- | --- | --- |
| 54469 | `DBMS_MIN_REVISION_WITH_ROWS_BEFORE_AGGREGATION` | `ProfileInfo` appends `rows_before_aggregation` and its calculated flag after `calculated_rows_before_limit`. | server to client | Implemented | Boundary tests for `ProfileInfo` below and at the gate |
| 54470 | `DBMS_MIN_PROTOCOL_VERSION_WITH_CHUNKED_PACKETS` | Addendum writes client send/receive chunked capability strings. Server hello includes server send/receive chunked capability strings. Default negotiation can remain `notchunked`. | both | Implemented | Boundary tests for addendum write and hello read alignment |
| 54471 | `DBMS_MIN_REVISION_WITH_VERSIONED_PARALLEL_REPLICAS_PROTOCOL` | Server hello includes parallel replicas protocol version. Client addendum includes supported parallel replicas protocol version. | both | Implemented | Boundary tests for hello/addendum below and at the gate |
| 54472 | `DBMS_MIN_PROTOCOL_VERSION_WITH_INTERSERVER_EXTERNALLY_GRANTED_ROLES` | Query packet includes serialized externally granted roles before the interserver secret hash. Normal client queries send an empty roles string. | client to server | Implemented | Boundary tests for query packet layout below and at the gate |
| 54473 | `DBMS_MIN_REVISION_WITH_V2_DYNAMIC_AND_JSON_SERIALIZATION` | NativeWriter selects Dynamic and structured JSON V2 instead of V1, omitting the historical maximum type/path count from their structure prefixes. | server to client | Reads the explicit prefix; writes compatible Dynamic V1 and JSON text or V1 for older servers | Real Native queries and inserts on both sides of the gate |
| 54474 | `DBMS_MIN_REVISION_WITH_SERVER_SETTINGS` | Server hello includes settings serialized as strings with flags. Client must consume them to keep the stream aligned. | server to client | Implemented | Boundary tests for hello read alignment with empty and non-empty settings |
| 54475 | `DBMS_MIN_REVISION_WITH_QUERY_AND_LINE_NUMBERS` | `ClientInfo` appends `script_query_number` and `script_line_number`. | client to server | Implemented | Boundary tests for `ClientInfo.write` below and at the gate |
| 54476 | `DBMS_MIN_REVISON_WITH_JWT_IN_INTERSERVER` | `ClientInfo` appends an optional JWT marker/string for interserver queries. Normal client queries send marker `0`. | client to server | Implemented | Boundary tests for `ClientInfo.write` below and at the gate |
| 54477 | `DBMS_MIN_REVISION_WITH_QUERY_PLAN_SERIALIZATION` | Server hello appends query plan serialization version. ClickHouse also adds client packet `QueryPlan = 13`. | server to client, client enum | Implemented | Boundary tests for hello read alignment and packet name coverage |
| 54478 | `DBMS_MIN_REVISON_WITH_PARALLEL_BLOCK_MARSHALLING` (upstream keeps the `REVISON` typo) | Interserver-only. `TCPHandler.cpp` `convertColumnsToBLOBs` wraps columns as `ColumnBLOB` (`SerializationDetached`: `writeVarUInt(size)` + compressed blob) solely for the distributed remote-to-initiator hop; gated by the `enable_parallel_blocks_marshalling` setting whose help text reads "Affects only distributed queries". The initiator's `RemoteSource` `UnmarshallBlocksTransform` calls `convertFrom()` to restore plain columns before the terminal client is served, so a direct client never reads the detached framing. `client_revision` in the gate is the initiator's revision on the interserver link, not a terminal client's. | interserver only | Accounted, no client-visible change (verified in reference checkout) | No client gate warranted; constant parity test and ledger entry |
| 54479 | `DBMS_MIN_REVISION_WITH_VERSIONED_CLUSTER_FUNCTION_PROTOCOL` | Server hello appends cluster function protocol version. | server to client | Implemented | Boundary tests for hello read alignment below and at the gate |
| 54480 | `DBMS_MIN_REVISION_WITH_OUT_OF_ORDER_BUCKETS_IN_AGGREGATION` | `BlockInfo` field `3` serializes a vector of signed bucket ids. | both | Implemented | Boundary tests for block info read/write below and at the gate |
| 54481 | `DBMS_MIN_REVISION_WITH_COMPRESSED_LOGS_PROFILE_EVENTS_COLUMNS` | Log/profile-events/table-columns blocks may be read through the compressed block stream. No payload shape change for ordinary data blocks. | server to client | Implemented | Unit coverage for packet routing when compression is disabled; integration smoke with logs/profile events |
| 54482 | `DBMS_MIN_REVISION_WITH_REPLICATED_SERIALIZATION` | `NativeWriter` preserves replicated columns instead of expanding them. The replicated kind stack and index/payload framing are visible in terminal result blocks. | server to client | Implemented: Replicated decoding, including Replicated over Sparse | Direct TCP coverage below and at `54482`; wire fixtures for index widths, nested state, and malformed payloads |
| 54483 | `DBMS_MIN_REVISION_WITH_NULLABLE_SPARSE_SERIALIZATION` | `NativeWriter` preserves Sparse for top-level `Nullable(T)` instead of expanding it. Sparse gaps represent `NULL` and the compact payload has no null-map bytes. | server to client | Implemented: Nullable Sparse decoding, including tuple children sent below the gate | Direct TCP coverage below and at `54483`; wire fixtures for null gaps, zero values, all-null data, and alignment |
| 54484 | `DBMS_MIN_PROTOCOL_VERSION_WITH_PROGRESS_IN_ASYNC_INSERT` | Server can send an existing-format `Progress` packet when an asynchronous INSERT finishes, before its final profile events. | server to client | Already handled by the INSERT response loop; no new decoder or framing | Real asynchronous native INSERT below and at the gate; check packet order and same-connection reuse |
| 54485 | `DBMS_MIN_REVISION_WITH_CLIENT_AGENT_IN_CLIENT_INFO` | `ClientInfo` appends `client_agent` after the optional JWT. | client to server | Implemented: empty string, no environment detection | Byte boundary tests and a real TCP query |
| 54486 | `DBMS_MIN_PROTOCOL_VERSION_WITH_INTERNAL_QUERY_FLAG` | `ClientInfo` appends the `is_internal` boolean. | client to server | Implemented: false for a terminal client | Byte boundary tests and a real TCP query |
| 54487 | `DBMS_MIN_REVISION_WITH_INTERSERVER_SECRET_TABLES_STATUS` | An interserver `TablesStatusRequest` carries a cluster-secret hash before the request body. | interserver only | Accounted: `asynch` does not send `TablesStatusRequest` | Source check; no direct-client bytes |
| 54488 | `DBMS_MIN_PROTOCOL_VERSION_WITH_INTERSERVER_CURRENT_ROLES` | `ClientInfo` appends an optional role list; its presence byte is required even for an initial TCP query. | client to server | Implemented: absent marker `0` | Byte boundary tests and a real TCP query |
| 54489 | `DBMS_MIN_REVISION_WITH_CURRENT_AGGREGATION_VARIANT_SELECTION_METHOD` | Distributed connections disable two-level aggregation when a peer predates compatible method selection. The cutoff is `54489` in 26.8.57.3 LTS and `54497` in 26.11.12.3 stable. | interserver only | Accounted: LTS milestone recorded, no direct-client framing change | Source check on both tags |
| 54490 | `DBMS_MIN_REVISION_WITH_HTTP_HANDLER_IN_CLIENT_INFO` | HTTP `ClientInfo` adds `http_handler_name` and `http_request_url`; TCP `ClientInfo` omits both. | HTTP-origin `ClientInfo` only | Accounted: no TCP fields | Byte alignment at the gate and a real TCP query at `54491` |
| 54491 | `DBMS_MIN_REVISION_WITH_QUANTILE_DETERMINISTIC_SKIP_DEGREE` | Version 1 of the `quantileDeterministic` aggregate state appends its `UInt8` skip degree after the samples; version 0 omits it. | Native aggregate state payload | Unsupported on both sides of the gate; supported aggregate states are unchanged | Source check; no expansion of state support |
| 54492 | `DBMS_MIN_REVISION_WITH_STRING_WITH_SIZE_STREAM_SERIALIZATION` | Native String streams carry cumulative little-endian UInt64 byte offsets, then concatenated bytes. Some internal String streams keep default serialization. | both | Implemented on the negotiated revision | Independent real server SELECT and Native INSERT validation below and at the gate; exact and malformed wire fixtures |
| 54493 | `DBMS_MIN_REVISION_WITH_UNIQ_STATE_VERSION_1` | `uniq` can carry a version 1 state with 64-bit hashes. Native state type names can become `AggregateFunction(1, uniq, ...)`. | Native aggregate state payload | `uniq` states remain unsupported, with or without a version | Real `count`/`sum`/`avg` state queries and unsupported state recovery |
| 54494 | `DBMS_MIN_REVISION_WITH_MERGE_COMBINATOR_STATE_VERSION` | The `-Merge` combinator forwards the wrapped function's state version rather than reporting 0. | Native aggregate state payload | No layout change for supported `count`, `sum`, and `avg` states | Source check and real supported state queries across both gates |
| 54495 | `DBMS_MIN_REVISION_WITH_INSERT_RETURNING` | An INSERT with separately sent data has an input sample and timezone announcement, followed by SELECT-style result packets that may arrive before upload ends. No new packet IDs. | both | Implemented: concurrent upload and result read, buffered cursor result | Early multi-block output, separate schemas, timezone, errors/cancel, and the 54494 boundary |
| 54496 | `DBMS_MIN_PROTOCOL_VERSION_WITH_PROFILE_EVENTS_IN_SECONDARY_INSERT` | A shard can send its final `ProfileEvents` report to the distributed INSERT initiator after consuming the upload. | interserver only | Accounted: normal client-side profile packet layout is unchanged | `TCPHandler::sendInsertProfileEvents` and `RemoteInserter::onFinish` source check |
| 54497 | `DBMS_MIN_REVISION_WITH_CURRENT_AGGREGATION_VARIANT_SELECTION_METHOD` | Stable servers support a new two-level aggregation key selection method. Distributed queries disable two-level merging for incompatible peers. This is the same upstream symbol as LTS revision `54489`, not another `BlockInfo` field. | interserver only | Accounted: negotiated client default, no new direct-client fields | Source check on both tags and real stable negotiation |

## Direct TCP evidence for 54482 and 54483

Shipped `NativeWriter::getSerializationAndColumn` uses both gates in
[26.3.77.6](https://github.com/ClickHouse/ClickHouse/blob/v26.3.77.6-lts/src/Formats/NativeWriter.cpp)
and [26.8.57.3](https://github.com/ClickHouse/ClickHouse/blob/v26.8.57.3-lts/src/Formats/NativeWriter.cpp).
[`TCPHandler::initBlockOutput`](https://github.com/ClickHouse/ClickHouse/blob/v26.8.57.3-lts/src/Server/TCPHandler.cpp)
uses that writer for direct client results. The captures below used an official
26.8.57.3 server (server revision `54492`) and an uncompressed terminal `asynch`
connection at each specified client revision. No `Distributed` table, Keeper,
or interserver connection was involved.

### Replicated (54482)

```sql
SELECT wide, arrayJoin([3, 5, 7]) AS tail
FROM (SELECT repeat(toString(number), 16) AS wide FROM numbers(2))
SETTINGS enable_lazy_columns_replication = 1, max_threads = 1;
```

At `54481`, `wide` is sent dense and `asynch` reads the six rows correctly. At
`54482` and `54483`, the `String` payload starts with `01 04 06 01 00 00 00 01
01 01 02`: custom flag `1`, kind-stack tag `4` (Replicated), row count `6`
(VarUInt), index width `1` (UInt8), six zero-based indexes (`0,0,0,1,1,1`), and
nested row count `2` (VarUInt). The two length-prefixed strings follow, then the
`tail` column with values `3,5,7,3,5,7`. Before the fix, the reader treated tag
`4` as Sparse, lost alignment, and timed out in the probe.

[`SerializationReplicated`](https://github.com/ClickHouse/ClickHouse/blob/v26.8.57.3-lts/src/DataTypes/Serializations/SerializationReplicated.cpp)
defines index widths of 1, 2, 4, or 8 bytes (little-endian), and delegates state
prefix/suffix to the nested serialization. The nested state prefix precedes
this index framing, not the nested row payload. The reader validates row count,
index width, and index bounds, then expands values decoded by the existing type
reader. The writer can serialize a slice of indexes with the full nested column;
unused nested values are valid and the nested count need not be at most the outer
row count. [`SerializationInfo`](https://github.com/ClickHouse/ClickHouse/blob/v26.8.57.3-lts/src/DataTypes/Serializations/SerializationInfo.cpp)
defines tag `5` for explicit stacks (element enum values differ from tags).
On 26.8.57.3, applying the same `arrayJoin` to a stored sparse `Nullable(String)`
returned kind `04` with dense nested Nullable at `54482`, and
`05 03 00 01 03` (Replicated over Sparse) at `54483`. Both layouts are covered.
Unsupported kinds report `DataError`; Detached remains outside terminal-client
scope (see `54478`).

### Nullable Sparse (54483)

```sql
CREATE TABLE native_nullable_sparse (n Nullable(UInt8), tail UInt8)
ENGINE = MergeTree ORDER BY ()
SETTINGS min_bytes_for_wide_part = 0,
         ratio_of_defaults_for_sparse_serialization = 0.1,
         serialization_info_version = 'with_types',
         nullable_serialization_version = 'allow_sparse';
INSERT INTO native_nullable_sparse VALUES (NULL, 11), (0, 12), (NULL, 13), (7, 14), (NULL, 15);
SELECT n, tail FROM native_nullable_sparse;
```

`system.parts_columns.serialization_kind` reports `Sparse` for `n`. At `54482`,
the wire uses dense Nullable with a null map and `asynch` reads all rows
correctly. At `54483` the payload is `01 01 01 01 81 80 80 80 80 80 80 80 40
00 07`: custom flag `1`, kind-stack tag `1` (Sparse), two default runs of length
`1`, an end-of-granule run of length `1` (VarUInt with bit 62 set), then the
compact `UInt8` values `0,7`. The next byte starts the `tail` column name; there
are no null-map bytes. Before the fix, `asynch` consumed the values as a null
map, misread bytes from `tail`, and raised `UnknownTypeError` in the probe. Its
Sparse expansion also filled omitted Nullable rows with the underlying type
default rather than `None`.
[`SerializationSparse`](https://github.com/ClickHouse/ClickHouse/blob/v26.8.57.3-lts/src/DataTypes/Serializations/SerializationSparse.cpp)
uses an implicit null map for compact values; the gaps alone encode `NULL`.
Dense Nullable still reads its explicit map and ordinary Sparse still fills
with the type default.

The downgrade at `54483` tests the **top-level** column type. With the same
storage settings, `Tuple(Nullable(UInt8), UInt8)` sent custom metadata
`01 00 01 00` (flag, Default tuple, Sparse first child, Default second child)
at both `54482` and `54483` on 26.8.57.3. The reader parses
[`SerializationInfoTuple`](https://github.com/ClickHouse/ClickHouse/blob/v26.8.57.3-lts/src/DataTypes/Serializations/SerializationInfoTuple.cpp)
metadata before reading any state prefix and follows the child kind even below
`54483`. Array, Map, Dynamic, and Nullable use ordinary `SerializationInfo`;
their nested payloads have type-specific state but no Tuple-style child-kind
metadata. Client writes already use default serialization; neither gate
requires a new client write format.

## Direct TCP handling for 54484–54491

The gate sources are pinned to [26.8.57.3 LTS](https://github.com/ClickHouse/ClickHouse/blob/v26.8.57.3-lts/src/Core/ProtocolDefines.h)
and [26.11.12.3 stable](https://github.com/ClickHouse/ClickHouse/blob/v26.11.12.3-stable/src/Core/ProtocolDefines.h).
Both versions' `ClientInfo::write` and `ClientInfo::read`
([LTS](https://github.com/ClickHouse/ClickHouse/blob/v26.8.57.3-lts/src/Interpreters/ClientInfo.cpp),
[stable](https://github.com/ClickHouse/ClickHouse/blob/v26.11.12.3-stable/src/Interpreters/ClientInfo.cpp))
place the `54485`, `54486`, and `54488` fields in that order after the JWT
marker and any JWT payload, before the query settings. Gate `54490` is inside
only the HTTP interface branch, not part of this TCP suffix.

For a native INSERT queued with `async_insert=1` and `wait_for_async_insert=1`,
`TCPHandler::processInsertQuery`
([LTS](https://github.com/ClickHouse/ClickHouse/blob/v26.8.57.3-lts/src/Server/TCPHandler.cpp),
[stable](https://github.com/ClickHouse/ClickHouse/blob/v26.11.12.3-stable/src/Server/TCPHandler.cpp))
sends the final `Progress` starting at `54484`, then reports profile events.
[ClickHouse #103148](https://github.com/ClickHouse/ClickHouse/pull/103148)
introduced the gate to preserve older clients' INSERT packet expectations.
`asynch` already drains `Progress` and `ProfileEvents` through `EndOfStream`
after sending the data and the empty block. Real TCP tests compare `54483` and
`54484`, read the inserted rows on the same connection, and check the presence
and order of packets rather than assuming nonzero counters or exactly one
`ProfileEvents` packet.

The aggregation cutoff is checked by the server's distributed connections,
not by a terminal client. The `54491` state version is selected by
[`AggregateFunctionQuantile::getVersionFromRevision`](https://github.com/ClickHouse/ClickHouse/blob/v26.8.57.3-lts/src/AggregateFunctions/AggregateFunctionQuantile.h);
[`ReservoirSamplerDeterministic`](https://github.com/ClickHouse/ClickHouse/blob/v26.8.57.3-lts/src/AggregateFunctions/ReservoirSamplerDeterministic.h)
writes the trailing skip degree. Finalized quantile values are not aggregate
states and are unaffected.

## Native String size streams (54492)

[NativeWriter (26.8.57.3)](https://github.com/ClickHouse/ClickHouse/blob/v26.8.57.3-lts/src/Formats/NativeWriter.cpp)
and [NativeReader (26.11.12.3)](https://github.com/ClickHouse/ClickHouse/blob/v26.11.12.3-stable/src/Formats/NativeReader.cpp)
select the layout from the negotiated revision, not the custom-kind flag. An
`N`-item String stream writes `N` little-endian `UInt64` cumulative byte offsets
from zero, then the concatenated bytes. Empty values repeat the previous offset;
there are no separators or terminators. Below `54492`, each value is still
length-prefixed. This is independent of the `54473` Dynamic/JSON structure prefix.

The layout applies to ordinary nested String streams, including compact Sparse
or Replicated values, Dynamic alternatives (including the outer SharedVariant
blob stream) and ordinary String data in structured JSON paths. FixedString,
LowCardinality dictionary keys, JSON-as-text (mode 1), JSON shared-data map
entries, and protocol metadata strings keep their existing wire formats. Log
and ProfileEvents blocks use the same layout as ordinary blocks; their packet
headers do not change. This does not add support for typed paths in structured
JSON or interpretation of opaque shared-data values.

The reader validates each offset batch and reads each value without allocating a
second full-column payload. It enforces the Native row limit as a String offset
count limit and the upstream `2^48`-byte total payload limit, without allocating
from the declared total.

## Stable native revisions 54493–54497

The pinned [26.11.12.3 protocol definitions](https://github.com/ClickHouse/ClickHouse/blob/v26.11.12.3-stable/src/Core/ProtocolDefines.h)
are the source for the stable cutoff; the LTS `54489` cutoff is recorded
separately. [NativeWriter](https://github.com/ClickHouse/ClickHouse/blob/v26.11.12.3-stable/src/Formats/NativeWriter.cpp#L167)
selects versions only for versioned aggregate states. The [Merge combinator](https://github.com/ClickHouse/ClickHouse/blob/v26.11.12.3-stable/src/AggregateFunctions/Combinators/AggregateFunctionMerge.h#L46)
forwards the nested version at `54494`; `count`, `sum`, and `avg` are unaffected.
Unsupported states cannot be skipped safely; a failed decode closes the
connection instead of reusing a partially consumed stream.

For a separate upload, [TCPHandler](https://github.com/ClickHouse/ClickHouse/blob/v26.11.12.3-stable/src/Server/TCPHandler.cpp#L783)
sends the input sample and `TimezoneUpdate` (possibly empty) before the output
header. The client applies the announcement before encoding rows. The
[ordinary result loop](https://github.com/ClickHouse/ClickHouse/blob/v26.11.12.3-stable/src/Server/TCPHandler.cpp#L1767)
can write output rows while the client is still sending. The client reads them
concurrently and keeps the connection busy until both upload flush and response
completion. The final server Data block is not EOS; Totals/Extremes do not count
as returned rows. The [upstream client test](https://github.com/ClickHouse/ClickHouse/blob/v26.11.12.3-stable/tests/queries/0_stateless/05402_insert_returning_client.sh#L22)
exercises both `input()` and a large simultaneous transfer.

For `54496`, [RemoteInserter](https://github.com/ClickHouse/ClickHouse/blob/v26.11.12.3-stable/src/QueryPipeline/RemoteInserter.cpp#L173)
consumes the new final shard report. For `54497`, [MultiplexedConnections](https://github.com/ClickHouse/ClickHouse/blob/v26.11.12.3-stable/src/Client/MultiplexedConnections.cpp#L169)
negotiates the interserver aggregation method. Neither adds direct-client wire
fields.

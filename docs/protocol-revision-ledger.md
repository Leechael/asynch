# ClickHouse Native Protocol Revision Ledger

This ledger tracks native protocol revisions after the previous `asynch`
baseline (`54468`) through the advertised client revision (`54483`).
The two serialization revisions are reachable on a direct TCP connection.
The reader follows the per-column kinds that the server actually sends.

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
| 54473 | `DBMS_MIN_REVISION_WITH_V2_DYNAMIC_AND_JSON_SERIALIZATION` | No native TCP read/write branch found in the current reference checkout outside the protocol constant. | none | Accounted, no client-visible change | Constant parity test and ledger entry |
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

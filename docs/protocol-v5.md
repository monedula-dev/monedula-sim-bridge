# Wire bridge protocol, version 5: tables

Version 5 adds the simulator's Apache Iceberg tables: the host pushes each
committed table version, the bridge encodes real files from it and serves
them to stock engines (DuckDB, PyIceberg, Spark, Trino) through a read-only
Iceberg REST catalog and a read-only S3-compatible endpoint, both on
127.0.0.1. Everything else, every Kafka message included, is exactly as in
[version 4](protocol-v4.md). An additive part of version 5 emulates
Confluent Lightning Tables' query API (see Lightning Tables below); another,
which applies at version 4 as well, lets the host serve its own Kafka API
table (see API tables below).

Design: the website's
`docs/superpowers/specs/2026-11-27-kafka-sim-bridge-table-apis-design.md`
(sections 6-9 and 11; section 8 is this contract).

## Handshake: version 5 is negotiated, version 4 hosts are unchanged

- The host's `hello` keeps `"protocolVersion": 4`. A host that can do tables
  adds `"maxProtocolVersion": 5`:
  `{"type":"hello","protocolVersion":4,"maxProtocolVersion":5,"token":"<code>","kafkaBaseline":"kafka-4.4-stable"}`
- The bridge answers `{"type":"welcome","protocolVersion":5,...,"tables":true}`
  only when `maxProtocolVersion >= 5` and it serves tables (not started with
  `--no-tables`). Otherwise it answers `"protocolVersion": 4` without
  `tables`, byte for byte as a version 4 bridge, and ignores any `tables.*`
  message.
- A `hello` whose `protocolVersion` is not 4 is refused (`version`), as
  before.
- The host sends no `tables.*` message to a bridge that did not say
  `"tables": true`.

## Host -> bridge

Every message but `tables.reset` carries the generation of the last reset;
a message of another generation, or before any reset, is ignored.

```json
{"type":"tables.reset","generation":3,"epochMs":1795000000000}
```
Drop the mirror; every later message carries this generation. Sent after
pairing (generation 1) and on every non-forward change (undo, a Timeline
rewind, a free-play rebuild, a hydrate). `epochMs` is the wall clock at sim
time 0: every timestamp column, snapshot time and log time is shifted by it.

```json
{"type":"tables.files","generation":3,"table":"lkc-sim.orders","files":[
  {"id":"f-41","kind":"data","specId":0,"partition":{},"recordCount":2,
   "stats":{"1":{"min":"k1","max":"k2","nullCount":0}},
   "rows":[{"1":"k1","2":1200,"3":"orders","4":0,"5":7}]},
  {"id":"f-42","kind":"manifest","content":"data","specId":0,"addedSnapshotId":12,
   "entries":[{"status":"ADDED","snapshotId":12,"dataSequenceNumber":5,"fileSequenceNumber":5,"fileId":"f-41"}],
   "partitions":[]},
  {"id":"f-43","kind":"manifest_list","snapshotId":12,"manifestIds":["f-42"]}
]}
```
New immutable files of one table, in the simulator's shapes (`DataFile`,
`PositionDeleteFile`, `DeletionVectorFile`, `EqualityDeleteFile`,
`ManifestFile`, `ManifestListFile`, without `state`, `orphan`, `sizeBytes`
and `writtenAtMs`). Rows and stats are keyed by field id, partitions by
partition field name, timestamps in sim milliseconds. A data file must carry
its rows (`rows.length == recordCount`). A file id already encoded is
ignored (files are immutable).

```json
{"type":"tables.version","generation":3,"table":"lkc-sim.orders","version":7,
 "metadata":{"formatVersion":2,"schemas":[],"currentSchemaId":0,"specs":[],"defaultSpecId":0,
   "lastPartitionId":999,"sortOrders":[],"defaultSortOrderId":0,"snapshots":[],"refs":{},
   "snapshotLog":[],"metadataLog":[],"lastSequenceNumber":5,"lastColumnId":5,
   "properties":{},"createdAtMs":0},
 "writer":"tableflow"}
```
The table's metadata at `version` (the `IcebergTable` fields), sent after
every file it references. The bridge encodes bottom-up (data and delete
files, manifests, manifest lists, `metadata.json`) and swaps the table's
pointer only when every file is stored. A version that names a file the
host never sent, or that cannot be encoded, is refused (logged) and the
previous version stays served. `writer` (`connectSink`, `tableflow`,
`redpandaIceberg`, `aivenIceberg`, `ursaTables`, absent for the table
client) picks the write refusal text.

```json
{"type":"tables.catalog","generation":3,"down":false,"tables":["lkc-sim.orders","redpanda.orders"]}
```
The catalog's state: down or up, and the tables it lists. A served table
absent here is dropped: `loadTable` answers 404 and its files `NoSuchKey`.
The bridge opens its table listeners at the first catalog that lists a
table.

```json
{"type":"tables.gone","generation":3,"fileIds":["f-12","f-13"]}
```
Files the frame shows deleted (expiry, orphan removal, drop); their keys
answer `NoSuchKey`. A metadata file id is matched through the later
versions' `metadataLog`.

```json
{"type":"tables.storage","generation":3,"down":true}
```
Object storage unavailable: every S3 read answers 503.

## What the bridge serves

- **Catalog** `http://127.0.0.1:19181` (`--catalog-port`), no prefix:
  `GET /v1/config` (its `endpoints` name the read routes only),
  `GET /v1/namespaces` (with `parent`), `GET`/`HEAD
  /v1/namespaces/{ns}`, `GET /v1/namespaces/{ns}/tables`, `GET`/`HEAD
  /v1/namespaces/{ns}/tables/{table}` (`snapshots=all|refs`,
  `If-None-Match`/`ETag`). A dotted name's last part is the table, the
  rest namespace levels; a name without a dot is in namespace `default`.
  `loadTable`'s `config` and its one `storage-credentials` entry (prefix
  `s3://monedula-sim/`) carry `s3.endpoint`, `s3.path-style-access=true`,
  `s3.region=us-east-1`, `client.region=us-east-1` (the Java FileIO's
  name for it) and the dummy keys `sim`/`sim`.
- **Errors**: every write route (any method but GET and HEAD) answers 403
  `ForbiddenException`, also while the catalog is down; while the
  simulator's catalog is down or no host is paired, every read route answers
  503 `ServiceUnavailableException`; past `--tables-max-bytes` 503
  `SlowDownException`; a missing namespace or table 404
  `NoSuchNamespaceException` / `NoSuchTableException`; an unknown route 400.
- **S3** `http://127.0.0.1:19182` (`--s3-port`), bucket `monedula-sim`,
  path-style: `GET` (with a single `Range`: 206 and `Content-Range`) and
  `HEAD` of a key from memory, any signature accepted. `NoSuchKey`,
  `NoSuchBucket` (404), `InvalidRange` (416), `ServiceUnavailable` (503),
  `NotImplemented` (501) for listing. Every write (`PUT`, `POST`, `DELETE`)
  answers 403 `AccessDenied` with the catalog's write refusal for the table
  whose location holds the key ("Access Denied: " and the 403 message
  above), so an engine's `INSERT`, which uploads its data files before it
  commits, fails with the words the catalog would give.
- **Paths**: table location `s3://monedula-sim/g<generation>/<ns>/<table>`;
  `metadata/<version, 5 digits>-<uuid>.metadata.json` (the uuid is derived
  from the table UUID and the version, since `tables.version` does not carry
  the metadata file's id); `metadata/snap-<snapshot id>-<file id>.avro`;
  `metadata/<file id>-m0.avro`; `data/<partition path>/<file id>.parquet`;
  `data/<partition path>/<file id>-deletes.parquet`; `data/<file id>.puffin`.
- **Security**: only `Host: 127.0.0.1:<port>` or `localhost:<port>`; any
  request with an `Origin` header is refused (403); no CORS headers. The
  listeners stay open once opened; when the host leaves the mirror is
  dropped (catalog 503, every key `NoSuchKey`).
- **Values**: `timestamp` columns are `timestamptz` (microseconds, shifted by
  `epochMs`); partition values over a timestamp column are recomputed on the
  shifted value; snapshot summaries' `added-files-size`,
  `removed-files-size` and `total-files-size` are real bytes.

## Lightning Tables (additive)

An emulation of Confluent Lightning Tables' HTTP query API, added within
version 5 (no version bump). Design: the website's table APIs spec, section
12 "Phase 2b". Confluent's documents, read 2026-11-28:
[Query a Lightning Table with the API](https://docs.confluent.io/cloud/current/lightning-tables/query/api.html),
[Execute SQL Statement](https://docs.confluent.io/cloud/current/ccloud/execute-query-v-1-statement/),
[Query Async Job Status](https://docs.confluent.io/cloud/current/ccloud/get-query-v-1-job-status/),
[SQL reference](https://docs.confluent.io/cloud/current/lightning-tables/query/sql-reference.html).

### Messages

- **Welcome**: a version 5 welcome with `"tables": true` adds
  `"lightning": true` unless the bridge runs with `--no-lightning` (or
  `--no-tables`, which drops both). A host sends `lightning.*` only to a
  bridge that said so; the bridge ignores `lightning.*` from a host it did
  not tell.
- **Host -> bridge**: `{"type":"lightning.tables","tables":["orders"]}`, the
  topics with a Lightning Table that is not Off, at the pairing (an empty
  list too) and on every change. The listener opens at the first non-empty
  list and stays open. A host that sent no `lightning.tables` during its
  pairing (an older playground) is sent no statement: the bridge answers
  503 itself.
- **Bridge -> host**: each statement as
  `{"type":"request","id":91,"connId":"","nodeId":0,"api":"lightning.query","apiVersion":0,"clientId":"<User-Agent>","expectResponse":true,"body":{"catalog":"env-sim","database":"lkc-sim","query":"SELECT ..."}}`:
  no connection, no `conn.open`. The host parses the SQL and runs it on its
  displayed frame with the Query tab's query.
- **Host -> bridge**: `{"type":"response","id":91,"body":{"table":"orders","columns":[{"name":"key","type":"VARCHAR","nullable":true},{"name":"ts","type":"BIGINT","nullable":true}],"rows":[["k1",1200]]}}`,
  or `{"body":{"error":{"status":400,"detail":"...","pointer":"/query"}}}`
  (status 400 or 404, `pointer` optional). Values are plain JSON; the
  bridge encodes them.

### What the bridge serves

On `http://127.0.0.1:19184` (`--lightning-port`), plain HTTP:

- `POST /query/v1` with Confluent's JSON body: `catalog_name` (environment
  id), `database_name` (Kafka cluster id) and `query` required;
  `options.max_result_rows` (an integer 1..200, the reference's schema; it
  truncates the host's rows), `options.result_format` (`JSON`, the
  default; `ARROW_STREAM` answers 400, not emulated), `client_info`
  (ignored). `Authorization: Basic ...` is accepted and not checked; a
  request without it is answered too.
  - **200**: `{"api_version":"query/v1","kind":"Statement","result":{"result_format":"JSON","schema":{"columns":[{"name":"key","type":{"type":"VARCHAR","nullable":true,"length":2147483647}},{"name":"ts","type":{"type":"BIGINT","nullable":true}}]},"data":[["k1","1200"]]}}`:
    every value a string (a number in base 10, a boolean `"TRUE"` or
    `"FALSE"`), null as null; `CHAR`, `VARCHAR`, `BINARY` and `VARBINARY`
    carry `length` 2147483647 (unbounded, the reference).
  - **202 Accepted** when the host has not answered within 10 s (the
    reference's "10s processing barrier") or the JSON result is over 4 MiB
    (its "data sets exceed 4 MiB"):
    `{"api_version":"query/v1","kind":"Statement","result":{"statement_id":"statement_1b2c3d4e5f6a","environment_id":"env-sim","kafka_cluster_id":"lkc-sim","topic_name":"orders"}}`
    and `Location: /query/v1/jobs/env-sim/lkc-sim/orders/statement_1b2c3d4e5f6a/status`.
    `topic_name` is the table the host answered for, or for a statement
    not answered yet the name after `FROM` or `DESCRIBE`. The job keeps
    waiting for the host up to 30 s (the relay's request timeout).
  - **Errors** in Confluent's shape, `{"errors":[{"id":"<uuid>","status":"400","title":"Bad Request","detail":"...","source":{"pointer":"/query"}}]}`:
    400 for a malformed body, a missing field (pointer `/catalog_name`,
    `/database_name`, `/query`), bad options and the host's 400s; 404 from
    the host; 405 for another method; 500 for a host answer the bridge
    cannot read or a host that did not answer in time; 503 while no host is
    paired or the paired host serves no Lightning Tables (as the catalog).
- `GET /query/v1/jobs/{environment_id}/{kafka_cluster_id}/{topic_name}/{statement_id}/status`:
  `{"api_version":"query/v1","kind":"JobStatus","result":{"state":"RUNNING","result_urls":[]}}`,
  `"SUCCEEDED"` with one URL in `result_urls`, or `"FAILED"` with
  `"errors":[{"id":"<uuid>","status":"200","code":"FE_STATEMENT_FAILED","title":"Statement Failed","detail":"..."}]`
  (the reference's `job_failed` example). An unknown statement, or a path
  naming another environment, cluster or topic, answers 404
  `FE_STATEMENT_NOT_FOUND` ("No background statement '<id>' was found.").
  The 64 newest asynchronous statements are kept, in memory.
- `GET /lightning-results/<statement_id>.json`: the result document, as
  inline. It stands in for the presigned cloud storage URL and, like cloud
  storage, refuses a request that carries an `Authorization` header (400).
- Every response carries `X-Request-Id`. The Host and Origin checks are the
  table listeners' (403 in the `errors` shape); no CORS headers.

Not emulated: HTTPS (Confluent's JDBC driver adds `https://` and refuses
`http://` endpoints, so it cannot connect), `ARROW_STREAM`, `SHOW TABLES`'
result (the host answers 400: no document names its columns),
authentication (401, 403 per principal), rate limits (429), private
endpoints.

## API tables (additive)

A host may serve a system whose Kafka API surface is not Kafka 4.4's
(Apache Iggy's Kafka gateway 0.2.0 is the first) and ask the bridge to
advertise and accept exactly that surface. Added without a version bump, as
Lightning Tables were, and **it applies at version 4 as well**: a bridge
started with `--no-tables` pairs at 4 and still serves API tables. Design:
the website's `docs/superpowers/specs/2026-12-19-iggy-gateway-bridge-design.md`
(sections 3.2 and 4).

### Messages

- **Hello**: a host that can send a table adds `"apiTables": true`:
  `{"type":"hello","protocolVersion":4,"maxProtocolVersion":5,"apiTables":true,"token":"<code>","kafkaBaseline":"kafka-4.4-stable"}`.
- **Welcome**: a bridge with this feature (2.1.0 and later) answers
  `"apiTables": true` only when the hello offered it, at whatever version it
  pairs. A hello without it gets the welcome it got before, byte for byte
  (no `apiTables` field). A host sends no `apis` to a bridge that did not
  say `"apiTables": true`; the bridge ignores `apis` from a host it did not
  tell (and a 2.0.x bridge ignores the field anyway).
- **Cluster**: the cluster message gains an optional `apis` object:

  ```json
  {"type":"cluster","brokers":[{"id":"gateway-1","nodeId":1,"alive":true}],"controllerId":1,
   "apis":{"name":"iggy-kafka-gateway-0.2.0","features":false,"maxFrameBytes":8388608,
     "keys":[{"key":0,"min":3,"max":9,"advertisedMin":0},{"key":1,"min":4,"max":12},{"key":18,"min":0,"max":3}]}}
  ```

  - Absent or `null`: the bridge's own Kafka 4.4 table, its features and
    its bytes exactly as without this feature.
  - `name`: for the bridge's log only.
  - `keys`: each served key with the versions accepted, `min` to `max`.
    `advertisedMin` (Produce only, below `min`): the minimum ApiVersions
    reports (KAFKA-18659, see below).
  - `features`: `false` reports no features in ApiVersions (no
    `SupportedFeatures`, no `FinalizedFeatures`, no
    `FinalizedFeaturesEpoch`); `true` or absent reports the bridge's own
    (see version 4, "Features").
  - `maxFrameBytes`: a request frame larger than this closes the
    connection. Absent: the bridge's own cap, 100 MiB, which also bounds it.

### What the bridge serves

- The table replaces the Kafka one for every listener: in ApiVersions, as
  the firewall (a key outside it, or a version outside its range, closes the
  connection, as before), and for a too high ApiVersions version (above the
  table's ApiVersions maximum: the v0 body with `35`). Rows go out sorted by
  key.
- The bridge serves `keys` intersected with what it can relay: a key it does
  not relay is left out, a minimum below its own floor is raised, a maximum
  above its own maximum is capped, a row with no version left is left out,
  `advertisedMin` on a key other than Produce is ignored. Each is logged
  once per table change and never advertised. A table without ApiVersions
  (key 18) gets the bridge's own row for it.
- Produce with `advertisedMin` below `min`: ApiVersions reports
  `advertisedMin`; a request at a version in `[advertisedMin, min)` is read:
  with `acks=0` it is dropped (no response, nothing relayed to the host),
  any other `acks` closes the connection, as the gateway does
  (`gateways/kafka/tests/version_firewall_tests.rs` in apache/iggy
  `kafka-gateway-0.2.0`).
- The ACL keys (29 to 31), which the bridge answers itself, are answered only
  while the table lists them; otherwise they close the connection like any
  unlisted key.
- A change of what is served (the Kafka table to a host's table, back, or
  one table to a different one) closes every client connection, as a host
  leaving does, so each client negotiates ApiVersions again. The listeners
  follow the brokers list as before. A cluster message with the same table
  changes nothing. When the host leaves, the table goes back to Kafka's.

### `offsetDelete`

OffsetDelete (key 47, v0 only), relayed only while a served table lists it;
the Kafka 4.4 table does not advertise it, so a client never sends it
otherwise.

Request body: `{"group":"g1","topics":[{"name":"orders","partitions":[0,1]}]}`

Response body:
`{"error":0,"topics":[{"name":"orders","partitions":[{"partition":0,"error":0},{"partition":1,"error":86}]}]}`

- Deletes the group's committed offsets of those partitions.
- `error` is group-level: `69` GROUP_ID_NOT_FOUND for an unknown group,
  `16` NOT_COORDINATOR off the coordinator, `15` with no alive broker. A
  non-zero `error` is the whole answer: the bridge sends the client no
  partitions, as Kafka does.
- Per partition: `86` GROUP_SUBSCRIBED_TO_TOPIC while a member of the group
  subscribes to the topic, `3` for an unknown topic or partition.
- Only the coordinator answers, as for `deleteGroups`.
- A partition the host left out gets `15` from the bridge; on a host timeout
  or no host the bridge answers a group-level `15`.

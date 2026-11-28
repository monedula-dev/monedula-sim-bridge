# Wire bridge protocol, version 5: tables

Version 5 adds the simulator's Apache Iceberg tables: the host pushes each
committed table version, the bridge encodes real files from it and serves
them to stock engines (DuckDB, PyIceberg, Spark, Trino) through a read-only
Iceberg REST catalog and a read-only S3-compatible endpoint, both on
127.0.0.1. Everything else, every Kafka message included, is exactly as in
[version 4](protocol-v4.md).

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
`redpandaIceberg`, `aivenIceberg`, absent for the table client) picks the
write refusal text.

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

# Changelog

All notable changes to monedula-sim-bridge are documented here.
The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Fixed

- OffsetFetch v2+ answers a group error (`NOT_COORDINATOR`,
  `COORDINATOR_NOT_AVAILABLE`, `STALE_MEMBER_EPOCH` and the like) with the
  group's error code and no topics, as Apache Kafka does. It used to repeat
  the code on every requested partition too, which librdkafka handles, and
  reports to the application, as partition errors.

## [2.1.0] - 2026-12-22

### Added

- Served API tables (additive, at protocol version 4 or 5,
  `docs/protocol-v5.md` "API tables"): a host's `hello` may offer
  `"apiTables": true`, and the bridge answers it in `welcome`; a hello
  without it gets the welcome and the ApiVersions bytes of 2.0.x. The
  cluster message's optional `apis` (`name`, `features`, `maxFrameBytes`,
  `keys` with `min`, `max` and Produce's `advertisedMin`) then replaces the
  Kafka 4.4 table for every listener: in ApiVersions (rows sorted by key; no
  features with `"features": false`), as the firewall, and for a too high
  ApiVersions version. Only what the bridge relays is served: other keys
  are left out and wider ranges cut, each logged. A frame above
  `maxFrameBytes` closes the connection; Produce below its minimum but at or
  above `advertisedMin` is dropped with `acks=0` and closes the connection
  otherwise (KAFKA-18659, as Apache Iggy's Kafka gateway does); the ACL keys
  are answered only while the table lists them. A change of table closes
  every client connection so clients negotiate again; the table goes back to
  Kafka's when the host leaves. Serving Apache Iggy's Kafka gateway 0.2.0
  table, ApiVersions v3 and v1 match the gateway's own golden bytes.
- OffsetDelete (key 47, v0) relayed as the new request `offsetDelete`
  (`{"group":"g","topics":[{"name":"t","partitions":[0]}]}`, answered with a
  group-level `error` and per-partition codes), only when a served API table
  lists it; the Kafka 4.4 table does not advertise it.
- `internal/fakehost` gains a gateway mode (`DialGateway`: one node, Apache
  Iggy's Kafka gateway 0.2.0 table, its refusals of transactions), and the
  end-to-end tests run franz-go against it.

### Fixed

- ApiVersions advertises Produce from v0, as Apache Kafka 4.4.0 does
  (KAFKA-18659: `ProduceRequest.json` accepts 3-13, and
  `ApiKeys.PRODUCE_API_VERSIONS_RESPONSE_MIN_VERSION` reports 0 on the client
  listener because librdkafka needs it); it advertised v3. Produce v0 to v2
  still closes the connection, whatever its `acks`, as Kafka rejects them.
  The Kafka table's ApiVersions bytes change by that one value.

## [2.0.0] - 2026-12-11

### Changed

- **Breaking:** the Go module path is now
  `github.com/monedula-dev/monedula-sim-bridge/v2`, as semantic import
  versioning requires for a v2 release. Install with
  `go install github.com/monedula-dev/monedula-sim-bridge/v2/cmd/monedula-sim-bridge@latest`;
  the old path keeps resolving to 1.0.x. The release archives are unchanged
  in name and layout.
- Built with Go 1.27.5 (`toolchain` in `go.mod`), which has security fixes
  in `net/http`, `encoding/json`, `mime` and `mime/multipart`.
- Dependency updates: `twmb/franz-go` v1.22.4 with `pkg/kmsg` v1.15.3 and
  `pkg/kadm` v1.20.1 (security fixes: a field too long for its length
  prefix is refused instead of encoded with a wrapped length),
  `klauspost/compress` v1.20.5, `pierrec/lz4/v4` v4.1.35 and
  `coder/websocket` v1.8.16.

### Added

- Tables (protocol v5, negotiated: a host's `hello` keeps
  `protocolVersion` 4 and offers `maxProtocolVersion` 5; the bridge pairs at
  5 with `"tables": true`, else at 4 exactly as before). The host pushes its
  Apache Iceberg tables (`tables.reset`, `tables.files`, `tables.version`,
  `tables.catalog`, `tables.gone`, `tables.storage`, `docs/protocol-v5.md`)
  and the bridge encodes real files from them, id for id: `metadata.json`
  (format v2 and v3), Avro manifest lists and manifests with field ids and
  the required header metadata, Parquet data, position delete and equality
  delete files with field ids, Puffin deletion vectors, real sizes. It
  serves them read-only on 127.0.0.1: an Iceberg REST catalog
  (`--catalog-port`, default 19181; 503 while the simulator's catalog is
  down or no tab is paired, 403 on every write) and an S3-compatible subset
  from memory (`--s3-port`, default 19182; GET with Range, HEAD). Only
  `Host` 127.0.0.1 or localhost is accepted and any request with an
  `Origin` header is refused. `--no-tables` turns it all off;
  `--tables-max-bytes` caps the mirror (256 MiB). New dependencies:
  `parquet-go/parquet-go` (Apache-2.0) and `twmb/avro` (MIT). A write to a
  table names its writer: the Iceberg Kafka Connect sink, Confluent
  Tableflow, Redpanda Iceberg Topics, Aiven Iceberg Topics or StreamNative
  Ursa's compaction service; so does an upload to the S3 subset (403
  `AccessDenied`), the step where an engine's `INSERT` stops. `loadTable`
  hands out the region as `s3.region` and `client.region` (the Java FileIO's
  name: Spark and Trino need it).
- Confluent Lightning Tables' query API, emulated (protocol v5, additive: a
  version 5 welcome with `"tables": true` adds `"lightning": true`; the host
  lists its Lightning Tables with `lightning.tables` and answers
  `lightning.query` requests, `docs/protocol-v5.md`). On 127.0.0.1, plain
  HTTP (`--lightning-port`, default 19184; `--no-lightning` or
  `--no-tables` keeps it closed), opened once a paired host lists a
  Lightning Table: `POST /query/v1` with Confluent's body (`catalog_name`,
  `database_name`, `query`, `options.max_result_rows` 1-200,
  `options.result_format` `JSON`), Basic auth accepted and not checked,
  answered inline in Confluent's JSON result envelope (`api_version`,
  `kind`, `result.schema.columns` with Flink types, `result.data` as
  strings); `202 Accepted` with a statement id and `Location` when the tab
  takes over 10 s or the result is over 4 MiB, then `GET
  /query/v1/jobs/{env}/{lkc}/{topic}/{statement_id}/status` (`RUNNING`,
  `SUCCEEDED` with `result_urls`, `FAILED` with `FE_STATEMENT_FAILED`) and
  the result from `/lightning-results/<id>.json`, which refuses an
  `Authorization` header as cloud storage does. Errors in Confluent's
  `errors` shape with an `X-Request-Id` on every response; 503 while no tab
  is paired or the tab serves no Lightning Tables; the Host and Origin
  checks of the table listeners. Not emulated: `ARROW_STREAM` (400), HTTPS
  (Confluent's JDBC driver needs it), authentication and rate limits.

## [1.0.1] - 2026-11-30

### Fixed

- A `go install ...@v1.0.0` build printed `dev` as its version (in
  `--version`, the start banner and the version sent to the playground); it
  now prints the module version. The release archives were not affected.
- `go.mod` retracts v1.0.0, so `go install ...@latest` skips it and a request
  for it by name warns.

## [1.0.0] - 2026-11-30

The first release.

### Added

- A local bridge between stock Apache Kafka® clients and the
  [Kafka Simulator](https://monedula.dev/kafka-simulator/) playground: one
  listener per simulated broker on 127.0.0.1 (from port 19092), and a
  WebSocket on 127.0.0.1:19190 to the playground tab, which answers the
  requests from its simulated cluster (protocol v4, `docs/protocol-v4.md`).
- Pairing with a six-character code printed at start; the WebSocket accepts
  only the simulator's origins and one tab at a time (a second gets close
  code 1008, "busy").
- Produce, fetch, metadata and list offsets; idempotent producers; consumer
  groups with the classic protocol (join, sync, heartbeat, leave, commit and
  fetch offsets); create topics; describe configs and cluster; list and
  describe groups (ListGroups, DescribeGroups, ConsumerGroupDescribe), so
  admin UIs such as Kafbat UI show the cluster, its topics, messages and
  groups; log directories and the KRaft quorum (DescribeLogDirs,
  DescribeQuorum); topic config changes, partitions and deletion
  (IncrementalAlterConfigs, AlterConfigs, CreatePartitions, DeleteTopics) and
  group deletion (DeleteGroups); record deletion (DeleteRecords), which moves
  a partition's log start offset in the playground, as Kafbat UI's "Clear
  messages" or `kafka-delete-records.sh` do. The ACL APIs (DescribeAcls,
  CreateAcls, DeleteAcls) answer 54 SECURITY_DISABLED, as a broker with no
  authorizer, so admin UIs show ACLs as not enabled. ApiVersions reports
  `metadata.version` 4.4-IV0.
- gzip, snappy, lz4 and zstd produce batches are decompressed, with a size
  guard.
- `--ws-port`, `--base-port` and `--version` flags.
- Release builds for Linux, macOS and Windows on amd64 and arm64, with
  cosign-signed checksums and an SBOM per archive.
- `--tick-ms` (50..1200, default 1200) sets the tick interval, and `welcome`
  carries it as `tickMs` so the host steps the sim by as much: shorter ticks
  for tests against the headless host.
- Transactions (protocol v4, transaction version 1): AddPartitionsToTxn
  (v0-3), AddOffsetsToTxn (v0-4), EndTxn (v0-4) and TxnOffsetCommit (v0-4)
  are advertised and relayed to the playground's transaction coordinator,
  FindCoordinator key type 1 and InitProducerId with a transactional id
  reach it, and a produce batch's transactional bit is forwarded. Fetch and
  ListOffsets forward the isolation level and OffsetFetch `requireStable`;
  Fetch answers the last stable offset from the playground, so a
  `read_committed` consumer reads only committed records and is moved past
  aborted ones, never past an open transaction. A protocol v3 playground is
  refused at `hello`.
- Requests of one connection are handled concurrently, up to 64, reaching the
  playground and answered in the order the client sent them. A client that
  pipelines many small produce requests (librdkafka without idempotence, the
  kcat default) no longer waits a tick per request and times out.
- DescribeTransactions (v0) and ListTransactions (v0-2) are advertised and
  relayed to the playground's transaction coordinator (protocol v4), so
  `kafka-transactions.sh describe` and `list` and admin UIs show a real
  client's transactions: state, producer id and epoch, timeout, start time
  and partitions; ListTransactions filters by state, producer id, duration
  and transactional id pattern, each broker listing the ids it coordinates.
- DescribeProducers (v0) and WriteTxnMarkers (v1-2) are advertised and
  relayed to the playground (protocol v4), so `kafka-transactions.sh
  describe-producers`, `find-hanging` and `abort` work: a partition's
  replicas list its real clients' producers with the open transaction's
  start offset, and an admin's abort marker on the partition leader ends that
  transaction behind the coordinator, as in Kafka (the LSO moves on, its
  records become aborted). WriteTxnMarkers v0 is not advertised: Kafka 4.0
  removed it.
- KIP-848 consumer groups (protocol v4): ConsumerGroupHeartbeat v0-1 is
  advertised, as Kafka 4.x does, and relayed to the playground, so a Java
  consumer with `group.protocol=consumer` or franz-go with
  `ServerSideBalancer()` joins with the consumer protocol. OffsetFetch v9+
  forwards the member id and epoch, OffsetCommit v9+ the member epoch, so
  the playground checks them (113 STALE_MEMBER_EPOCH). A setup without
  KIP-848 answers the first heartbeat 35, and franz-go falls back to the
  classic protocol.
- ConsumerGroupDescribe reports each member's type: 0 for a classic member
  of a consumer group (online migration between the protocols), 1 for a
  consumer-protocol one, from the playground's optional `memberType`; and a
  member's server-side regular expression, from the optional
  `subscribedTopicRegex`.
- Transaction markers as control batches (protocol v4): a fetch entry the
  playground marks `control` (a real client's commit or abort marker, which
  takes an offset there as in Kafka) is encoded as Kafka writes a marker: a
  batch of its own with the transactional and control attributes, the
  producer id and epoch, base sequence -1 and one control record. Clients
  skip it and move their position past it in the same fetch, so committed
  positions after a transaction match Kafka's. `welcome` says
  `controlBatches: true`; the playground sends markers only to a bridge that
  says so.
- Transaction version 2 (KIP-890 part 2, protocol v4): when the playground's
  setup finalizes `transaction.version` 2 (its cluster message's
  `transactionVersion`), ApiVersions reports the feature finalized at 2
  (supported 0-2 from ApiVersions v4) with a new features epoch, and EndTxn
  and TxnOffsetCommit up to v5, so Kafka 4.x Java clients and franz-go take
  the part 2 flow: Produce v12 and TxnOffsetCommit v5 add their partition or
  group themselves, and EndTxn v5 answers the producer id and epoch the end
  bumped to. Setups at version 1 keep EndTxn and TxnOffsetCommit at v4 and
  report no such feature.
- Metadata by topic id resolves ids the relay had not learned yet, by
  asking the playground for every topic, so a consumer with a KIP-848
  regex subscription (Java `subscribe(SubscriptionPattern)`), which learns
  its topics only by id from its assignment, gets their names.
- Static members (protocol v4): SyncGroup v3+, Heartbeat v3+, LeaveGroup v3+
  (per member) and OffsetCommit v7+ forward the client's `group.instance.id`
  as the optional `groupInstanceId`, so the playground checks it against the
  member id (82 FENCED_INSTANCE_ID) as Kafka does, in classic groups and for
  classic members of a KIP-848 consumer group; a LeaveGroup by instance id
  alone (an admin's) is answered per member. JoinGroup v9+ relays the
  playground's optional `skipAssignment` for a static leader that rejoined a
  stable group.
- Recreated topics (protocol v4): the cluster message's optional `topics`
  lists every served topic with its topic id, and the relay replaces the ids
  it knows with it as it reads the message. A topic deleted and created again
  under the same name has a new id, as in Kafka, so a request with the old id
  gets 100 UNKNOWN_TOPIC_ID. A new id learned for a known name from a
  metadata answer drops the old one too.

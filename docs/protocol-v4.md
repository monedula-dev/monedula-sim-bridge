# Wire bridge protocol, version 4

Version 4 adds transactions: transactional produce (the batch's transactional
bit), `read_committed` fetches and offset lookups, `requireStable` offset
fetches, transaction coordinators (`findCoordinator` key type 1,
`initProducerId` with a transactional id), and the transaction APIs
`addPartitionsToTxn`, `addOffsetsToTxn`, `endTxn` and `txnOffsetCommit` (see Transactions below), with
`describeTransactions` and `listTransactions` for admin tools, and
`describeProducers` and `writeTxnMarkers` for hanging transactions. It also adds KIP-848 consumer groups:
`consumerGroupHeartbeat`, the member fields of `offsetFetch`, member epochs
on `offsetCommit`, and real consumer groups in `listGroups`,
`describeGroups` and `consumerGroupDescribe`.
Version 3 added what admin tools such as Kafbat UI, Kpow and
`kafka-consumer-groups.sh` need: group listing and description
(`listGroups`, `describeGroups`, `consumerGroupDescribe`), log directories
and the KRaft quorum (`describeLogDirs`, `describeQuorum`), topic config
changes, partitions and deletion (`alterConfigs`, `createPartitions`,
`deleteTopics`), group deletion (`deleteGroups`), record deletion
(`deleteRecords`), the `metadata.version` feature, and `listOffsets`
timestamp lookups (`offsetsForTimes`) from the records. The ACL APIs are
answered by the bridge itself (see ACLs below).
Version 2 (M1) added idempotent produce, consumer groups, offsets, topic
creation and config/cluster description, a produce throttle, and bridge-side
decompression. Peers of different versions refuse each other at `hello`.

The JSON messages between `monedula-sim-bridge` (the bridge) and the engine
host (the playground tab, later a headless Node process), over one WebSocket.
This file is the contract: the TypeScript types in
`src/kafka-simulator/bridge/protocol.ts` and the Go structs in the bridge repo
both follow it, and a change here bumps `PROTOCOL_VERSION`.

## Transport

- The bridge listens on `ws://127.0.0.1:<wsPort>/` (default 19190).
- One engine host at a time. The bridge refuses a second socket while one is
  paired: the bridge accepts the upgrade and closes the socket with code 1008,
  reason "busy" (a browser cannot observe an HTTP status at a WebSocket
  upgrade). The host shows this as "Another tab is already connected to this
  bridge."
- The bridge accepts the upgrade only when `Origin` is in its allowlist:
  `https://monedula.dev`, `https://www.monedula.dev`, `http://localhost:4321`,
  `http://127.0.0.1:4321` (Astro dev and preview).
- Every message is one UTF-8 JSON text frame with a `type` field.
- Byte payloads (record keys and values) are base64 (standard alphabet, with
  padding). `null` means a null key or value.

## Handshake

1. Host -> bridge: `{"type":"hello","protocolVersion":4,"token":"<pairing code>","kafkaBaseline":"kafka-4.4-stable"}`
2. Bridge -> host, on success: `{"type":"welcome","protocolVersion":4,"bridgeVersion":"0.2.0","basePort":19092,"tickMs":1200,"controlBatches":true}`
   (`tickMs`: the tick interval, see Ticks. A host that predates the field
   steps 1200 ms per tick. `controlBatches`: the bridge encodes a fetch
   record's `control` as a control batch, see `fetch`; the host sends
   transaction markers only to a bridge that says so.)
   On a wrong token or version: `{"type":"refused","reason":"token"|"version"}`, then the bridge closes the socket.
   The host checks `welcome.protocolVersion` too and closes on a mismatch,
   showing "This bridge is a different version: update monedula-sim-bridge."
3. Host -> bridge: a `cluster` message (below), before the bridge opens any
   Kafka listener.

The pairing code is 6 characters from `ABCDEFGHJKMNPQRSTUVWXYZ23456789`,
generated per bridge run and printed to its terminal.

## Cluster

Host -> bridge, after `welcome` and again whenever a broker is added, killed,
restarted or removed:

```json
{"type":"cluster","brokers":[{"id":"broker-1","nodeId":1,"alive":true}],"controllerId":1,"transactionVersion":2,
 "topics":[{"name":"orders","topicId":"6ba7b810-9dad-11d1-80b4-00c04fd430c8"}]}
```

- `transactionVersion` (v4): the `transaction.version` the served setup
  finalizes. At `2` the bridge's ApiVersions reports the feature finalized at
  2 (supported 0-2 from ApiVersions v4) with a new features epoch, and EndTxn
  and TxnOffsetCommit up to v5; absent or `1`, the feature is not reported
  and both stop at v4 (see Transactions).
- `topics` (v4): every served topic with its topic id. A topic deleted and
  created again under the same name has a new id, as in Kafka, so the bridge
  replaces the ids it knows with this list as soon as it reads the message
  (before any later response): an id of a topic that is gone or was
  recreated names nothing, and a request with it gets `100`
  UNKNOWN_TOPIC_ID from the bridge (Fetch, Produce v13, OffsetCommit and
  OffsetFetch v10, DeleteTopics v6, Metadata by id). Absent (an older host):
  the bridge learns ids from metadata and create answers only; a new id
  learned for a known name drops the old one.

- `nodeId` is the number the host uses for that broker everywhere in Kafka
  responses: the numeric suffix of `broker-<n>`, else its 1-based index.
- A multi-region free-play cluster is served as its first region; a cluster
  with no regions (the stretched topologies tag brokers with their DC as
  `region`) is served whole.
- The bridge listens on `basePort + nodeId - 1` for every broker with
  `alive: true` and closes the listener (and its connections) for the others.

## Connections

Bridge -> host:

- `{"type":"conn.open","connId":"c1","nodeId":1}` when a client connects.
- `{"type":"conn.client","connId":"c1","clientId":"console-producer","softwareName":"apache-kafka-java","softwareVersion":"4.1.0"}`
  after the client's first request that carries a client id (software fields
  from `ApiVersions` v3+, empty strings when absent).
- `{"type":"conn.close","connId":"c1"}` when the client or the bridge closes it.
- Connection ids are unique per bridge run. After a re-pair, the host ignores
  requests and events for connection ids it has not seen `conn.open` for
  since pairing (the bridge closes every Kafka connection when a host leaves).
- A host groups connections into apps by `clientId`: one app is one client id,
  however many connections it opens (one per broker is normal).

## Ticks

Bridge -> host every `tickMs` of wall time (1200 ms unless the bridge runs
with `--tick-ms`): `{"type":"tick","seq":42}`. The host advances the
simulation by `tickMs` of sim time per tick (spec "Clock"), so sim time stays
wall time. A shorter tick answers requests sooner (the host settles produces
and dispatches queued records once per tick); it is meant for tests against
the headless host, the playground tab keeps the default.

## Requests and responses

Bridge -> host:

```json
{"type":"request","id":17,"connId":"c1","nodeId":1,"api":"produce","apiVersion":9,"clientId":"console-producer","expectResponse":true,"body":{}}
```

Host -> bridge: `{"type":"response","id":17,"body":{}}`.

- `id` is unique per bridge run.
- `expectResponse: false` only for Produce with `acks: 0`; the host must not
  answer it.
- The bridge answers `ApiVersions` itself and never forwards it. It advertises
  exactly the APIs this document lists, each from Kafka 4.x's minimum version
  up to the lower of Kafka 4.x's and `kmsg`'s maximum. Produce is advertised
  from v0 and accepted from v3, as Kafka 4.4.0 does (KAFKA-18659: librdkafka
  needs v0 in the list); a Produce v0 to v2 closes the connection, whatever
  its `acks`.
  A host whose hello offers `apiTables` may replace this table with its own
  (see "API tables" in [version 5](protocol-v5.md); it applies at version 4
  too).
- Topic ids: the host gives each topic's id in `metadata`; the bridge maps
  names to ids itself for request and response versions that carry ids
  (Fetch v13+, Produce v13+). Ids only need to be stable per topic name.
- `joinGroup` waits for a rebalance: its timeout is the request's
  `rebalanceTimeoutMs + 5000`. `syncGroup` uses `sessionTimeoutMs + 5000` of
  the member's last join (the bridge remembers it per connection), else 30000.
- When the host has not answered within the request's timeout (Produce
  `timeoutMs`, Fetch `maxWaitMs + 5000`, otherwise 30000 ms), the bridge answers
  the client itself with a retriable error (`REQUEST_TIMED_OUT` for Produce,
  `NOT_LEADER_OR_FOLLOWER` for Fetch partitions, an empty error response for the
  rest) and drops a late host answer.

Error codes are Kafka's numeric codes: 0 none, 1 OFFSET_OUT_OF_RANGE,
3 UNKNOWN_TOPIC_OR_PARTITION, 5 LEADER_NOT_AVAILABLE,
6 NOT_LEADER_OR_FOLLOWER, 7 REQUEST_TIMED_OUT, 15 COORDINATOR_NOT_AVAILABLE,
16 NOT_COORDINATOR, 19 NOT_ENOUGH_REPLICAS, 22 ILLEGAL_GENERATION,
23 INCONSISTENT_GROUP_PROTOCOL, 25 UNKNOWN_MEMBER_ID, 27 REBALANCE_IN_PROGRESS,
36 TOPIC_ALREADY_EXISTS, 37 INVALID_PARTITIONS, 38 INVALID_REPLICATION_FACTOR,
44 POLICY_VIOLATION, 45 OUT_OF_ORDER_SEQUENCE_NUMBER,
46 DUPLICATE_SEQUENCE_NUMBER, 47 INVALID_PRODUCER_EPOCH,
40 INVALID_CONFIG, 42 INVALID_REQUEST, 48 INVALID_TXN_STATE,
54 SECURITY_DISABLED (bridge only), 68 NON_EMPTY_GROUP, 69 GROUP_ID_NOT_FOUND,
76 UNSUPPORTED_COMPRESSION_TYPE,
79 MEMBER_ID_REQUIRED, 100 UNKNOWN_TOPIC_ID; version 4 adds, for
transactions, 49 INVALID_PRODUCER_ID_MAPPING, 50 INVALID_TRANSACTION_TIMEOUT,
51 CONCURRENT_TRANSACTIONS, 53 TRANSACTIONAL_ID_AUTHORIZATION_FAILED,
55 OPERATION_NOT_ATTEMPTED, 88 UNSTABLE_OFFSET_COMMIT, 90 PRODUCER_FENCED,
and for KIP-848, 35 UNSUPPORTED_VERSION, 81 GROUP_MAX_SIZE_REACHED,
82 FENCED_INSTANCE_ID, 110 FENCED_MEMBER_EPOCH, 111 UNRELEASED_INSTANCE_ID,
112 UNSUPPORTED_ASSIGNOR, 113 STALE_MEMBER_EPOCH;
version 4 (transaction listing): 105 TRANSACTIONAL_ID_NOT_FOUND,
128 INVALID_REGULAR_EXPRESSION; version 4 (hanging transactions):
52 TRANSACTION_COORDINATOR_FENCED.

Any error response may carry `"message":"..."` next to `error`; the bridge
passes it as the Kafka error message where the API version has one.

### `metadata`

Request body: `{"topics":["orders"],"allowAutoTopicCreation":true}` or
`{"topics":null}` for all topics (`allowAutoTopicCreation` absent means false).

Response body:

```json
{
  "brokers":[{"nodeId":1,"host":"127.0.0.1","port":19092,"rack":"rack-a"}],
  "controllerId":1,
  "topics":[{"name":"orders","topicId":"<uuid>","error":0,
    "partitions":[{"partition":0,"leader":1,"leaderEpoch":0,"replicas":[1,2,3],"isr":[1,2],"error":0}]}]
}
```

- `brokers` lists alive brokers only, with `port = basePort + nodeId - 1` and
  the broker's `rack` (`null` when it has none), as `describeCluster` does.
- `topicId` is a stable UUID derived from the topic name (see `topicId.ts`).
- A requested topic that does not exist: `error: 3`, no partitions. With
  `allowAutoTopicCreation: true` the host creates it as `createTopics` would
  with the defaults (1 partition, replication factor `min(3, alive brokers)`)
  and answers `error: 5` for it in this response, as a broker does.
- A partition with no leader: `leader: -1`, `error: 5`.
- Topics asked for by id: the bridge maps the ids it learned from earlier
  answers to names. An id it has not learned (a KIP-848 assignment names
  topics by id, and a regex subscription never asks for the names) makes it
  ask for every topic first (`{"topics":null}`), learn their ids, and then
  ask for the names; an id no topic has is `UNKNOWN_TOPIC_ID` (100).

### `produce`

Request body:

```json
{"acks":-1,"timeoutMs":30000,"transactionalId":null,"topics":[{"name":"orders","partitions":[{"partition":0,
  "producerId":4001,"producerEpoch":0,"baseSequence":17,"txn":true,
  "records":[{"key":null,"value":"aGVsbG8=","headers":0}]}]}]}
```

- `producerId` is `-1` (and `producerEpoch` / `baseSequence` `-1`) for a
  non-idempotent batch.
- The bridge decodes record batches and decompresses gzip, snappy, lz4 and
  zstd. Only an unknown codec gets `76` from the bridge.
- `txn` (v4, absent when false): the batch's transactional bit. Such a batch
  is accepted only to a partition its open transaction added (KIP-890 part
  1): `48` otherwise, `47` for an old epoch, `49` for a producer id the
  transactional id does not hold; the setups' refusals are under
  Transactions. Its records hold the partition's LSO until the transaction
  ends.

Response body:

```json
{"throttleTimeMs":0,"topics":[{"name":"orders","partitions":[{"partition":0,"error":0,"baseOffset":12}]}]}
```

- Idempotent batches: the host keeps, per `(producerId, topic, partition)`, the
  last 5 accepted batches (`baseSequence` -> `baseOffset`, record count). A
  batch equal to one of them is answered `error: 0` with its original
  `baseOffset` and not appended again; a `baseSequence` other than the next
  expected one is `error: 45`; an unknown `producerId` or an old epoch is
  `error: 47`.
- `throttleTimeMs` is the produce quota (see `quota` in the host): the host
  still answers, and the client waits that long before its next produce.
- `acks: -1` with fewer in-sync replicas than the topic's
  `min.insync.replicas`: `error: 19`. `acks: 1` does not check it.

- Not the leader (the request's `nodeId` is not the partition leader, or the
  leader is dead): `error: 6` at once.
- `acks: 1`: answered once the leader has appended every record of the
  partition (its `leader_append` events).
- `acks: -1`: answered once the partition's high watermark is past the last
  appended offset.
- Unknown topic or partition: `error: 3`.

### `fetch`

Request body:

```json
{"maxWaitMs":500,"minBytes":1,"maxBytes":52428800,"isolationLevel":0,"topics":[{"name":"orders",
  "partitions":[{"partition":0,"fetchOffset":12,"partitionMaxBytes":1048576}]}]}
```

Response body:

```json
{"topics":[{"name":"orders","partitions":[{"partition":0,"error":0,"highWatermark":14,"logStartOffset":0,"lastStableOffset":14,
  "records":[{"offset":12,"timestamp":1200,"key":null,"value":"aGVsbG8="}]}]}]}
```

- Records are those materialized in the log with
  `fetchOffset <= offset < highWatermark`, in offset order, up to
  `partitionMaxBytes` of key and value bytes (at least one record). Offsets with
  no materialized record are gaps, which clients accept as after compaction.
- The request-level `minBytes` and `maxBytes` are not applied: a partition is
  never answered with empty `records` because other partitions used up the
  request's bytes.
- So a partition answer with `error: 0` and empty `records` always means no
  materialized record exists in `[fetchOffset, highWatermark)`. The bridge
  treats it as a tail gap and skips the client ahead to `highWatermark`.
- `fetchOffset` below `logStartOffset` or above `highWatermark`: `error: 1`.
- The request's `nodeId` is not the leader: `error: 6`.
- `highWatermark > fetchOffset` but nothing materialized in between (a tail
  gap): the host answers at once with `error: 0` and empty `records`, without
  parking.
- No records, `fetchOffset == highWatermark` and `maxWaitMs > 0`: the host
  parks the request and answers when a record becomes readable or
  `maxWaitMs` of wall time has passed (empty `records`).
- `timestamp` is the record's sim time in ms.
- A record written by a simulated producer has no real value; on a topic
  without `compact` it is served with its key as the value (so consumers see
  `M17`, not an empty value). A null value on a compacted topic is a tombstone
  and stays null.
- `isolationLevel` (v4): `0` read_uncommitted, `1` read_committed.
  `lastStableOffset` is the first offset of the partition's oldest open
  transaction (simulated or real), else the high watermark. For
  read_committed the readable end is the LSO instead of the high watermark
  in every rule above (records, the tail gap the bridge skips, parking), and
  records of aborted transactions are left out. No aborted-transactions list
  goes out and batches are not transactional: a Java consumer given an
  aborted producer id skips that producer's batches until its abort marker,
  and the simulator's own producers' markers have no offset to send.
  The consumer sees gaps where aborted records were, as on a compacted topic.
  read_uncommitted reads everything below the high watermark, aborted
  records included, as in Kafka.
- Transaction markers (v4): a real client's transaction's commit or abort
  marker takes an offset, as Kafka's control record does (not on WarpStream,
  which reserves no offset for them; simulated producers' markers take none).
  To a bridge whose welcome said `controlBatches`, the host answers each
  marker in the readable range as an entry
  `{"offset":14,"timestamp":...,"key":null,"value":null,"control":{"producerId":4001,"producerEpoch":0,"commit":true,"coordinatorEpoch":0}}`,
  in offset order with the records, under both isolation levels. The bridge
  encodes it as Kafka's leader writes a marker: a batch of its own with the
  transactional and control attributes (0x30), the producer id and epoch,
  base sequence -1, and one control record (key: version 0 and type 1 commit
  or 0 abort; value: version 0 and the coordinator epoch). Clients skip it
  and move their position past it, in the same fetch. To an older bridge the
  marker's offset is a gap.
- The host keeps at most the newest 1000 materialized records per partition
  of a topic that is materialized only because of the bridge; older offsets
  become gaps.

### `listOffsets`

Request body: `{"isolationLevel":0,"topics":[{"name":"orders","partitions":[{"partition":0,"timestamp":-1}]}]}`

Response body: `{"topics":[{"name":"orders","partitions":[{"partition":0,"error":0,"offset":14,"timestamp":-1}]}]}`

- `-1` latest is the high watermark and `-2` earliest is `logStartOffset`
  (0 when absent), both with `timestamp: -1`, as a Kafka broker answers these
  special lookups. `-4` (earliest local) answers as `-2`, since nothing is
  tiered, and `-5` (latest tiered) answers `offset: -1`.
- `-3` (max timestamp) answers the record with the largest timestamp (the
  first of equal ones) and that timestamp.
- A timestamp `>= 0` (`offsetsForTimes`) answers the first record whose
  timestamp is at least that, and the record's timestamp. Both read the
  materialized records below the high watermark (record timestamps are sim
  time in ms, as in `fetch`); when none matches, `offset: -1` and
  `timestamp: -1`, which a client reads as no such offset. The host never
  answers a found offset with a negative timestamp: the Java client throws on
  that (Kafbat UI, real e2e 2026-11-22).
- Not the leader: `error: 6`.
- `isolationLevel: 1` (v4, ListOffsets v2+): `-1` latest answers the last
  stable offset, and a `-3` or by-time hit at or past it answers
  `offset: -1`, as Kafka's read_committed lookup.

### `initProducerId`

Request body: `{"transactionalId":null,"transactionTimeoutMs":60000,"producerId":-1,"producerEpoch":-1}`

Response body: `{"error":0,"producerId":4001,"producerEpoch":0}`

- Any broker answers. Ids start at 4001 and increase per pairing.
- A non-null `transactionalId` (v4) goes to its transaction coordinator
  (`16` elsewhere): a new id gets a producer id (from the same ids) at epoch
  0; a known one its next epoch, and its open transaction is aborted (the
  old epoch is fenced). `transactionTimeoutMs` above 900000
  (`transaction.max.timeout.ms`) is `50`; an Ongoing transaction older than
  it is aborted and its epoch bumped. A request with a `producerId` resumes
  only from the current epoch, else `90`.
- A request carrying an existing `producerId` with its current epoch bumps the
  epoch (as a broker does after a client-side error); any other existing id is
  `error: 47`.

### `findCoordinator`

Request body: `{"keyType":0,"keys":["my-group"]}` (key type 0 = group; v4+
batches keys, older versions send one key in `keys`).

Response body: `{"coordinators":[{"key":"my-group","error":0,"nodeId":2,"host":"127.0.0.1","port":19093}]}`

- The coordinator of a group is the alive broker at index
  `fnv1a32(groupId) % aliveCount` of the alive brokers sorted by `nodeId`.
  When that broker dies the coordinator moves (members get `16` and look it up
  again).
- Key type 1 (transaction, v4): the same placement over the transactional id.

### `joinGroup`

Request body:

```json
{"groupId":"g1","sessionTimeoutMs":45000,"rebalanceTimeoutMs":300000,"memberId":"","groupInstanceId":null,
 "protocolType":"consumer","protocols":[{"name":"range","metadata":"<base64>"}]}
```

Response body:

```json
{"error":0,"generationId":1,"protocolName":"range","leader":"m-c1-1","memberId":"m-c1-1",
 "members":[{"memberId":"m-c1-1","groupInstanceId":null,"metadata":"<base64>"}]}
```

- Only the coordinator answers; any other node is `error: 16`.
- Classic protocol, real clients only. A group id that is a simulated group in
  the playground: `error: 23` with message "This group belongs to the
  simulator; use another group id".
- Empty `memberId`: `error: 79` with a new `memberId` (`m-<connId>-<n>`), as a
  v4+ broker does; the client joins again with it.
- The first rebalance of an empty group waits 3000 ms (Kafka's
  `group.initial.rebalance.delay.ms` default) for more members; later
  rebalances wait until every known member has rejoined or
  `rebalanceTimeoutMs` has passed, then drop the missing ones.
- The leader is the first member to join a generation; only the leader's
  answer carries `members`. The protocol chosen is the first protocol every
  member lists, else `error: 23`.
- Static membership (`groupInstanceId`, Kafka 4.4's
  `classicGroupJoinNewStaticMember`): a join with an empty `memberId` and an
  instance id gets a member id at once (no `79`). An instance id the group
  already has replaces that member: the new member id takes its place and
  its assignment, the old member's parked join or sync is answered `82`
  FENCED_INSTANCE_ID, and in a `Stable` group whose protocol does not change
  no rebalance starts (the answer carries the current generation; with
  `"skipAssignment":true` for the leader, which the bridge relays from
  JoinGroup v9). A known member id joining with another member's instance
  id is `82`.

### `syncGroup`

Request body:
`{"groupId":"g1","generationId":1,"memberId":"m-c1-1","assignments":[{"memberId":"m-c1-1","assignment":"<base64>"}]}`
(`assignments` empty except from the leader). From SyncGroup v3 the client's
`group.instance.id`, when it has one, as `"groupInstanceId":"i1"` (absent
otherwise); `heartbeat` from v3 and `offsetCommit` from v7 carry it the same
way. The host checks it as Kafka's `validateMember`: an instance id the group
does not have is `25`, one held by another member id `82` FENCED_INSTANCE_ID.

Response body: `{"error":0,"protocolName":"range","assignment":"<base64>"}`

- Answered once the leader's assignments arrived (the leader's own sync
  included). `error: 22` for a stale generation, `25` for an unknown member,
  `27` when a new rebalance started meanwhile.
- The host decodes each assignment (ConsumerProtocol assignment v0-v3) to
  show it on the canvas; it passes the bytes back unchanged.

### `heartbeat`

Request body: `{"groupId":"g1","generationId":1,"memberId":"m-c1-1"}`. Response body: `{"error":0}`.

- `27` while a rebalance is in progress, `22` / `25` as for `syncGroup`,
  `16` on a node that is not the coordinator.
- A member is evicted when no heartbeat, join or sync arrived for its
  `sessionTimeoutMs` of wall time; that starts a rebalance.

### `leaveGroup`

Request body: `{"groupId":"g1","members":[{"memberId":"m-c1-1"}]}`. Response body:
`{"error":0,"members":[{"memberId":"m-c1-1","error":0}]}`. Leaving starts a
rebalance for the others.

- From LeaveGroup v3 each member also carries its `groupInstanceId` when it
  has one. A member with an empty `memberId` and an instance id is removed by
  its instance id (an admin's removal, Kafka's
  `Admin.removeMembersFromConsumerGroup`); with both, the instance id must belong to that
  member id (`82` otherwise). The answer lists the members in the request's
  order, each with the `groupInstanceId` it was asked with.

### `offsetCommit`

Request body:
`{"groupId":"g1","generationId":1,"memberId":"m-c1-1","topics":[{"name":"orders","partitions":[{"partition":0,"offset":42,"metadata":null}]}]}`

Response body: `{"topics":[{"name":"orders","partitions":[{"partition":0,"error":0}]}]}`

- Generation `-1` with an empty member id is a simple (standalone) commit and
  is accepted for a group with no members.
- Otherwise `22` / `25` / `27` as for `syncGroup`, `16` off the coordinator.
- A KIP-848 consumer group (see `consumerGroupHeartbeat`): from request
  version 9 `generationId` is the member epoch (Kafka's
  `GenerationIdOrMemberEpoch`), and the commit is checked as Kafka 4.4.0's
  `ConsumerGroup.validateOffsetCommit` does: an unknown member `25`; a member
  of the consumer protocol on a version below 9 `35`; the member's current
  epoch accepted; a newer epoch `113`; an older epoch accepted per partition
  only when the member holds that partition (assigned or pending revocation)
  since an epoch at or below it (KIP-1251 assignment epochs), else the whole
  commit `113`. A commit with a negative epoch is accepted only while the
  group has no members.

### `offsetFetch`

Request body: `{"requireStable":false,"groups":[{"groupId":"g1","topics":null}]}`
(`topics: null` = all committed partitions; older versions send one group;
`requireStable` from version 4, OffsetFetch v7+). From request version 9
each group also carries `"memberEpoch":3` and, when the client sent one,
`"memberId":"..."` (an admin client sends none: `memberId` absent, epoch -1).

Response body:
`{"groups":[{"groupId":"g1","error":0,"topics":[{"name":"orders","partitions":[{"partition":0,"offset":42,"metadata":null,"error":0}]}]}]}`

- A partition with no committed offset: `offset: -1`.
- `requireStable: true` (v4; the Java consumer sets it with
  `isolation.level=read_committed`): a partition whose offset an open
  transaction has staged (a real client's `txnOffsetCommit`, or a simulated
  producer's `sendOffsetsToTransaction`) answers `error: 88` with
  `offset: -1`; the client retries.
- Committed offsets live in the host for the page session; they are never in
  a share link.
- A simulated group's id answers that group's committed offsets from the
  engine, read-only (`metadata: null`), as a broker answers any group;
  joining it or committing to it stays `23`.
- A KIP-848 consumer group with a `memberId`: as Kafka 4.4.0's
  `ConsumerGroup.validateOffsetFetch`, an unknown member is the group's
  `error: 25` and an epoch other than the member's current one `113`. No
  `memberId` with a negative epoch is always answered.

### `consumerGroupHeartbeat`

ConsumerGroupHeartbeat (key 68, v0-1), the KIP-848 consumer group protocol.
The bridge advertises it always, as Kafka 4.x does; a client uses it only
when asked to (Java `group.protocol=consumer`, franz-go
`ServerSideBalancer()`).

Request body:

```json
{"groupId":"g1","memberId":"<id>","memberEpoch":0,"instanceId":null,"rackId":null,"rebalanceTimeoutMs":300000,
 "subscribedTopicNames":["orders"],"subscribedTopicRegex":null,"serverAssignor":null,
 "topicPartitions":[]}
```

Response body:

```json
{"error":0,"memberId":"<id>","memberEpoch":3,"heartbeatIntervalMs":5000,
 "assignment":{"topicPartitions":[{"topicId":"<uuid>","partitions":[0,2]}]}}
```

- `null` in `subscribedTopicNames`, `subscribedTopicRegex` (v1+ only; absent
  before), `serverAssignor`, `instanceId`, `rackId` and `topicPartitions`
  means unchanged, `rebalanceTimeoutMs: -1` too, as in the Kafka request.
  `memberEpoch` 0 joins, -1 leaves, -2 is a static member's temporary leave.
- Topics travel as ids in both directions (`topicPartitions` lists the
  partitions the member owns); the host maps them to names with the stable
  ids `metadata` gives.
- Answered at once, never parked. `assignment` is `null` unless the member
  joined (epoch 0), sent a full request, or its assignment changed; it lists
  the partitions the member may own now, never one another member still
  owns. `heartbeatIntervalMs` is the broker's
  `group.consumer.heartbeat.interval.ms` (5000).
- Only the coordinator answers; `16` elsewhere, `15` with no alive broker.
  A host timeout or no host: `15` from the bridge, with `memberId: null`.
- A simulated group's id: `23` with the message above. A group id that is a
  real client's classic group with members: `23` (no online migration; an
  empty group of either type converts on the first join).
- Errors as Kafka 4.4.0's group coordinator: `42` for a malformed request
  (with Kafka's message, and for any `subscribedTopicRegex`, which the
  simulator does not resolve), `112` for a `serverAssignor` other than
  `uniform` and `range`, `25` for an unknown member, `110` for a member
  epoch the coordinator does not expect, `111` for an `instanceId` a live
  member holds, `82` for an `instanceId` held by another member id, `81`
  above `group.consumer.max.size`, `69` for a heartbeat (not a join) to a
  group that does not exist. A setup whose real
  implementation has no KIP-848 answers `35` with a message naming it
  (franz-go then falls back to the classic protocol).

### `createTopics`

Request body:
`{"timeoutMs":30000,"validateOnly":false,"topics":[{"name":"payments","numPartitions":3,"replicationFactor":3,"configs":[{"name":"cleanup.policy","value":"compact"}]}]}`
(`-1` partitions or replication factor = the defaults above).

Response body:
`{"topics":[{"name":"payments","error":0,"message":null,"topicId":"<uuid>","numPartitions":3,"replicationFactor":3}]}`

- Goes through the playground's own topic creation, with its free-play caps:
  over a cap is `error: 44` with a message naming the cap, an existing name
  `36`, a replication factor above the alive brokers `38`, a partition count
  below 1 `37`. Configs the playground does not model are ignored.
- `validateOnly: true` runs the same checks and creates nothing.

### `describeConfigs`

Request body: `{"resources":[{"type":2,"name":"orders","configNames":null}]}`
(type 2 topic, 4 broker; `configNames: null` = all).

Response body:
`{"resources":[{"type":2,"name":"orders","error":0,"configs":[{"name":"cleanup.policy","value":"delete","readOnly":false,"isDefault":true,"isSensitive":false}]}]}`

- Topic configs are the ones the playground models, with Kafka's names and
  default flags; broker resources answer `broker.rack` and the cluster's
  `default.replication.factor` and `min.insync.replicas`.
- An unknown topic: that resource `error: 3`.

### `describeCluster`

Request body: `{}`. Response body:
`{"error":0,"clusterId":"monedula-sim","controllerId":1,"brokers":[{"nodeId":1,"host":"127.0.0.1","port":19092,"rack":"rack-a"}]}`

### `listGroups`

Request body: `{"statesFilter":[],"typesFilter":[]}` (`statesFilter` v4+,
`typesFilter` v5+, empty when the request version has no such field).

Response body:
`{"error":0,"groups":[{"groupId":"g1","protocolType":"consumer","groupState":"Stable","groupType":"classic"}]}`

- Each broker lists the groups it coordinates (the `findCoordinator` broker),
  as Kafka does; admin clients ask every broker and merge.
- Groups: real clients' classic and KIP-848 consumer groups from the host
  coordinator, and the playground's own groups, read-only. A real KIP-848
  group is `groupType` `consumer`, `protocolType` `consumer`, in state
  `Empty`, `Assigning` (the group epoch is ahead of the target assignment),
  `Reconciling` (a member has not reached the target) or `Stable`. A simulated consumer group is
  `groupType` `classic` when its protocol is classic and `consumer` (KIP-848)
  otherwise, `protocolType` `consumer`; a simulated share group is `share` /
  `share`. A simulated group with no members, or a stopped one, is `Empty`.
- Both filters match case-insensitively; an empty filter keeps everything.
- `groupState` uses Kafka's names: `Empty`, `PreparingRebalance`,
  `CompletingRebalance`, `Stable` for classic groups, `Reconciling` for a
  KIP-848 group mid-rebalance.

### `describeGroups`

Request body: `{"groups":["g1"]}`

Response body:

```json
{"groups":[{"groupId":"g1","error":0,"groupState":"Stable","protocolType":"consumer","protocolData":"range",
  "members":[{"memberId":"m-c1-1","groupInstanceId":null,"clientId":"console-consumer","clientHost":"/127.0.0.1",
    "memberMetadata":"<base64>","memberAssignment":"<base64>"}]}]}
```

- Only the group's coordinator describes it; any other node answers that
  group `error: 16` (15 with no alive broker).
- Classic groups only, as Kafka 4.4's DescribeGroups: a real client's group,
  or a simulated consumer group with the classic protocol. Its members are
  the simulated members, with their own ids as client ids, a v0 subscription
  of the group's topics as metadata, and a v0 assignment in which a member
  owning partition id N owns N of every subscribed topic that has one.
- `protocolData` (the chosen assignor), `memberMetadata` and
  `memberAssignment` are set only while the group is `Stable`; otherwise they
  are empty strings, as a broker answers.
- A KIP-848 group (simulated or real) or share group is "not a classic
  group" and an
  unknown id "not found": from request version 6 `error: 69` with
  `"message":"Group <id> is not a classic group."` or `"Group <id> not found."`,
  before version 6 `error: 0`; both with `groupState: "Dead"` and no members.

### `consumerGroupDescribe`

Request body: `{"groups":["g1"]}`

Response body:

```json
{"groups":[{"groupId":"g1","error":0,"groupState":"Stable","groupEpoch":1,"assignmentEpoch":1,"assignorName":"uniform",
  "members":[{"memberId":"c1","instanceId":null,"rackId":null,"memberEpoch":1,"clientId":"c1","clientHost":"/127.0.0.1",
    "subscribedTopicNames":["orders"],
    "assignment":[{"topicId":"<uuid>","topicName":"orders","partitions":[0,1]}],
    "targetAssignment":[{"topicId":"<uuid>","topicName":"orders","partitions":[0,1]}]}]}]}
```

- KIP-848 consumer groups: real clients' groups from the host coordinator,
  with their real values, and the playground's own groups with the consumer
  protocol (the default cooperative-sticky assignor), read-only.
- A real group: `groupEpoch`, `assignmentEpoch` (the epoch of the target
  assignment), `assignorName` (the server assignor most members asked for,
  `uniform` by default), and per member its `memberEpoch`, client id, client
  host, instance and rack ids, subscribed topics, `assignment` (the
  partitions it owns now, those pending revocation included, which it is
  still responsible for) and `targetAssignment`, as Kafka 4.4.0 answers.
- Optional per member `subscribedTopicRegex`: the member's server-side
  regular expression (KIP-848 `SubscribedTopicRegex`); absent when it has
  none, and the bridge answers null.
- Optional per member `memberType`: `0` for a classic-protocol member of a
  consumer group (online migration between the protocols), `1` for a
  consumer-protocol member. Absent means `1`.
- A simulated group: `assignorName` is `uniform`, Kafka's default server-side
  assignor. The model has no group epoch: `groupEpoch`, `assignmentEpoch` and
  every `memberEpoch` are 1 for a group with members, 0 for an empty one.
  `targetAssignment` equals `assignment`.
- Any other group (classic, real, share) is `error: 69` with
  `"message":"Group <id> is not a consumer group."`, an unknown id `69` with
  `"Group <id> not found."`, as Kafka 4.4 answers: an admin client then
  describes the group with `describeGroups`.
- Only the coordinator answers; `16` elsewhere, `15` with no alive broker.
- The bridge sets `MemberType` (v1) to the member's `memberType`, 1
  (consumer protocol) when absent.

### `describeLogDirs`

Request body: `{"topics":null}` (all partitions) or
`{"topics":[{"topic":"orders","partitions":[0,1]}]}`.

Response body:
`{"error":0,"results":[{"error":0,"logDir":"/var/kafka-logs","topics":[{"name":"orders","partitions":[{"partition":0,"size":12288,"offsetLag":0}]}]}]}`

- The broker the request reached describes its own directory,
  `/var/kafka-logs`, with the partitions it hosts.
- Sizes are the terminal's teaching scale, records x 1 KiB, exactly what
  `kafka-log-dirs --describe` prints in the playground (`logDirEntries`).
  `offsetLag` is the high watermark minus this replica's log end offset.
- The bridge sends `TotalBytes` and `UsableBytes` (v4+) as -1 (unknown).

### `describeQuorum`

Request body: `{"topics":[{"topicName":"__cluster_metadata","partitions":[0]}]}`

Response body:

```json
{"error":0,"topics":[{"topicName":"__cluster_metadata","partitions":[{"partition":0,"error":0,
  "leaderId":1001,"leaderEpoch":0,"highWatermark":12,
  "currentVoters":[{"replicaId":1001,"logEndOffset":12},{"replicaId":1002,"logEndOffset":12}],
  "observers":[{"replicaId":1,"logEndOffset":12}]}]}]}
```

- Any broker answers. Controller node ids start above the brokers': the
  served cluster's voters, then its KIP-853 observers, in model order, are
  1001, 1002, ...
- The leader is the active controller (`-1` with none), the epoch the
  controller epoch, the high watermark the Raft one over the voters'
  `__cluster_metadata` offsets, as `kafka-metadata-quorum describe` prints in
  the playground. A voter's `logEndOffset` is its offset, capped at the
  leader's.
- Observers are the alive brokers at the high watermark (the model applies
  every committed record on every broker), then the KIP-853 controller
  observers.
- Another topic or partition: that partition `error: 3`. A cluster with no
  KRaft quorum (ZooKeeper, or the abstract controller): `error: 42` with
  `"message":"The command is only supported on KRaft clusters."`.
- The bridge sends directory ids as the zero UUID, fetch and caught-up
  timestamps as -1, and in v2 lists each voter in `Nodes` with no listeners.

### `alterConfigs`

IncrementalAlterConfigs and the legacy AlterConfigs both arrive as this API.

Request body:
`{"incremental":true,"validateOnly":false,"resources":[{"type":2,"name":"orders","configs":[{"name":"retention.ms","value":"60000","op":0}]}]}`
(`op`: 0 SET, 1 DELETE, 2 APPEND, 3 SUBTRACT; the legacy API sends every
entry as 0 with `incremental: false`).

Response body: `{"resources":[{"type":2,"name":"orders","error":0}]}`

- Topic configs: the playground terminal's `kafka-configs --alter` whitelist
  and parsers (`cli/configKeys.ts`), with the same per-implementation filter.
  Each change is a `config_change` action, as from the terminal. A resource
  is all or nothing.
- DELETE (or SET with a null value) resets a config to its default. APPEND and
  SUBTRACT apply to `cleanup.policy` only; another key is `42`.
- Legacy AlterConfigs replaces the topic's whole dynamic config: a modeled
  config it leaves out is reset to its default, as Kafka does.
- A config the simulator does not model, or a value its parser refuses:
  `error: 40` with a message. An unknown topic: `3`.
- Broker resources: `error: 42`, "no broker config is dynamic in the
  simulator" (the share link carries no broker config). Other resource types:
  `42`.
- `validateOnly: true` checks and changes nothing.
- While the playground cannot advance (paused, or the Timeline cursor
  mid-history) a change is not answered until the first tick that can, as
  `createTopics`; past the bridge's 30 s the client gets `7`, and the change
  still lands then.

### `createPartitions`

Request body:
`{"timeoutMs":30000,"validateOnly":false,"topics":[{"name":"orders","count":4,"assignments":null}]}`

Response body: `{"topics":[{"name":"orders","error":0}]}`

- As `kafka-topics --alter --partitions` in the playground terminal: a
  `config_change` of the topic's partition count.
- A count at or below the current one: `error: 37`. Above the free-play
  topology's per-topic cap, manual `assignments`, or a Connect sink's control
  topic: `44`. An unknown topic: `3`.
- Waits for a tick that can advance, as `alterConfigs`.

### `deleteTopics`

Request body: `{"timeoutMs":30000,"topics":[{"name":"payments"}]}` (the bridge
resolves v6 topic ids to names; an id it has not seen is `100` from the
bridge).

Response body: `{"topics":[{"name":"payments","error":0}]}`

- Any topic but the free-play base topology's leaves the live cluster, with
  no rebuild: an additional topic of the playground (added in the Topics
  panel or the terminal) as a recorded `remove_topic`, exactly as the Topics
  panel deletes it (the share link replays it), and a topic real clients
  created (createTopics or auto-create) as an `external_topic_remove`. The
  coordinator forgets the groups' committed offsets on it.
- A free-play base topic: `error: 44`. One a simulated producer, group, share
  group, mirror link, table or Connect sink uses: `44`, naming it. An unknown
  topic: `3`.
- Waits for a tick that can advance, as `alterConfigs`.

### `deleteGroups`

Request body: `{"groups":["g1"]}`

Response body: `{"groups":[{"groupId":"g1","error":0}]}`

- A real client's group with no members goes, with its committed offsets;
  `68` NON_EMPTY_GROUP while it has members, `69` when unknown.
- A simulated group: `68` while it runs members, `44` otherwise (the
  playground owns it).
- Only the coordinator answers; `16` elsewhere, `15` with no alive broker.

### `deleteRecords`

Request body:
`{"timeoutMs":30000,"topics":[{"name":"orders","partitions":[{"partition":0,"offset":-1}]}]}`
(`offset: -1` = the high watermark, as Kafka's `DeleteRecordsRequest.HIGH_WATERMARK`).

Response body:
`{"topics":[{"name":"orders","partitions":[{"partition":0,"error":0,"lowWatermark":14}]}]}`

- As Kafka 4.4.0's `ReplicaManager.deleteRecords` and
  `Partition.deleteRecordsOnLeader`: only the partition's live leader
  answers (`6` elsewhere or with no leader), `3` for an unknown topic or
  partition, `44` on a topic whose `cleanup.policy` is `compact` alone, `1`
  for an offset above the high watermark or a negative one other than `-1`,
  each with Kafka's message (DeleteRecords has no message field; the bridge
  logs it).
- Otherwise the partition's log start offset moves to the offset, as a
  recorded `delete_records` action (URL `DR:<topic>:<partition>:<offset>`,
  replayed by a share link like a terminal action); the records below it are
  gone, a fetch below it is `1` and a simulated consumer below it gets
  OFFSET_OUT_OF_RANGE and its `auto.offset.reset`. An offset at or below the
  current log start deletes nothing.
- `lowWatermark` is the partition's log start after the delete, at once: the
  simulated replicas share one log start, so there is no wait for followers
  (a broker answers the lowest log start of its alive replicas once they
  reach the offset). An open simulated transaction holds the log start at its
  first offset, and `lowWatermark` says so. `-1` with any error.
- A partition the host left out, or every partition on a host timeout or no
  host: `7` with `lowWatermark: -1`, from the bridge.
- Waits for a tick that can advance, as `alterConfigs`.

### Transactions (version 4)

The transaction version is the setup's (the cluster message's
`transactionVersion`): 2 on Apache Kafka 4.x and the setups built on it
(classic free play, the KIP-1163 draft, Inkless, Ursa), 1 on AutoMQ,
Redpanda, WarpStream, KafScale and Nisshi. At version 1 (KIP-98 with KIP-890
part 1) the bridge does not report the `transaction.version` feature, so
clients add every partition with `addPartitionsToTxn` before they produce
there. At version 2 (KIP-890 part 2) it reports it finalized at 2: Kafka 4.x
Java clients and franz-go then send Produce v12, which adds its partition to
the transaction, TxnOffsetCommit v5, which adds its group, and EndTxn v5,
which bumps the epoch at every end. Each transaction runs at the version its
client uses. The bridge advertises AddPartitionsToTxn v0-3 (v4+ is broker to
broker), AddOffsetsToTxn v0-4, EndTxn and TxnOffsetCommit v0-4 (v0-5 at
transaction version 2), and DescribeTransactions v0 and
ListTransactions v0-2, which show the coordinator's state to
`kafka-transactions.sh` and admin UIs, and DescribeProducers v0 and
WriteTxnMarkers v1-2 (v0 was removed in Kafka 4.0), which
`kafka-transactions.sh find-hanging` and `abort` use. The host runs one transaction coordinator
for the page session beside the group coordinator; its state survives a
coordinator broker kill and a re-pair.

- The coordinator of a transactional id is placed as a group's (see
  `findCoordinator`); `initProducerId` with a transactional id,
  `addPartitionsToTxn`, `addOffsetsToTxn` and `endTxn` off that broker are
  `16` (`15` with no alive broker). `txnOffsetCommit` goes to the group's
  coordinator.
- Producer fields: an unknown transactional id or another producer id is
  `49`; an older epoch is `90` PRODUCER_FENCED (from v2 of the API; `47`
  before), a newer one `47`.
- While an ended transaction is being written to the simulator (states
  PrepareCommit / PrepareAbort), the next `initProducerId`,
  `addPartitionsToTxn`, `addOffsetsToTxn` or a repeated `endTxn` is `51`
  CONCURRENT_TRANSACTIONS, which clients retry.
- A transaction holds every partition it wrote at its first record there (the
  LSO). A commit releases it and applies the offsets sent with
  `txnOffsetCommit`; an abort also marks the transaction's own records
  aborted (see `fetch`). Each end writes a commit or abort marker on every
  partition of the transaction, which takes an offset as Kafka's control
  record does (not on WarpStream, which reserves none), so log ends and
  committed positions after a transaction are Kafka's; `fetch` sends it as a
  control record.
- Setups, each as its own sources say: AutoMQ (Kafka's coordinator over its
  S3 streams), WarpStream and Redpanda Cloud Topics take transactions. On
  WarpStream and Redpanda Cloud Topics a transaction holds a partition from
  its first record's offset, which they assign after the send (the control
  plane's commit, the placeholder append). Nisshi answers `initProducerId`
  with a transactional id `53` TRANSACTIONAL_ID_AUTHORIZATION_FAILED;
  KafScale `35` UNSUPPORTED_VERSION (it implements no transaction API).
  Ursa and Inkless refuse a diskless topic in `addPartitionsToTxn` and
  `writeTxnMarkers` with `17` INVALID_TOPIC_EXCEPTION (Ursa in
  `txnOffsetCommit` too) and a transactional produce to it with `42`; the
  KIP-1163 draft refuses that produce with `48`. Their classic topics take
  transactions. WarpStream answers `describeProducers` and
  `writeTxnMarkers`, Redpanda `writeTxnMarkers`, `35`: they lack those APIs.

### `addPartitionsToTxn`

Request body:
`{"transactionalId":"tx-1","producerId":4001,"producerEpoch":0,"topics":[{"name":"orders","partitions":[0,1]}]}`

Response body:
`{"topics":[{"name":"orders","partitions":[{"partition":0,"error":0},{"partition":1,"error":0}]}]}`

- An unknown topic or partition is `3`, and every other partition of the
  request `55` OPERATION_NOT_ATTEMPTED: nothing is added.
- The first partition (or group) added opens the transaction (Ongoing) and
  starts its `transactionTimeoutMs`.

### `addOffsetsToTxn`

Request body:
`{"transactionalId":"tx-1","producerId":4001,"producerEpoch":0,"groupId":"g1"}`

Response body: `{"error":0}`. The group's offsets may then go into the
transaction with `txnOffsetCommit`.

### `endTxn`

Request body:
`{"transactionalId":"tx-1","producerId":4001,"producerEpoch":0,"committed":true}`

Response body: `{"error":0}`; from v5 at transaction version 2
`{"error":0,"producerId":4001,"producerEpoch":1}`, the producer id and epoch
the end bumped to (an error carries neither: the bridge answers `-1`).

- Answered at once; the host mirrors the end in the simulator as soon as it
  can advance and no record of the transaction is still in flight.
- No open transaction: `48`. A retry of an end that completed answers `0`,
  the other end `48`.
- v5 at transaction version 2, as Kafka 4.4's coordinator: an end bumps the
  epoch (a new producer id at the last epoch) and its markers carry the new
  one; a retry with the epoch before the bump answers `0` with the current
  id and epoch for the same end, `48` for the other, `51` while the end is
  still being written; an abort with nothing open bumps the epoch too; a
  commit with nothing open is `48`; another epoch is `90`.

### `txnOffsetCommit`

Request body:

```json
{"transactionalId":"tx-1","producerId":4001,"producerEpoch":0,"groupId":"g1",
 "generationId":5,"memberId":"m-c1-1","groupInstanceId":null,
 "topics":[{"name":"orders","partitions":[{"partition":0,"offset":42,"metadata":null}]}]}
```

(`generationId: -1`, `memberId: ""`, `groupInstanceId: null` for v0-v2,
which carry no member.)

Response body: `{"topics":[{"name":"orders","partitions":[{"partition":0,"error":0}]}]}`

- Only the group's coordinator answers; `16` elsewhere.
- The transaction must have added the group (`addOffsetsToTxn`), else `48`.
  From v5 at transaction version 2 the request adds the group itself.
- A request naming a member needs a member of the group's current generation
  (`25`, `22`); one naming none is accepted, as Kafka's transactional commit
  check. A simulated group's id is `23`. No `27` during a rebalance.
- The offsets are pending until the transaction commits (see `offsetFetch`),
  and dropped by an abort.

### `describeTransactions`

Request body: `{"transactionalIds":["tx-1"]}`

Response body:

```json
{"transactionStates":[{"transactionalId":"tx-1","error":0,"transactionState":"Ongoing",
  "transactionTimeoutMs":60000,"transactionStartTimeMs":1795500001200,"producerId":4001,"producerEpoch":0,
  "topics":[{"name":"orders","partitions":[0,1]},{"name":"__consumer_offsets","partitions":[17]}]}]}
```

- Only the transactional id's coordinator describes it (see
  `findCoordinator`); any other node answers that id `error: 16` (`15` with
  no alive broker). An unknown id is `105` TRANSACTIONAL_ID_NOT_FOUND, an
  empty one `42`. With an error the other fields are `""`, `0` and `[]`, as
  Kafka's defaults.
- `transactionState` uses Kafka's names: `Empty`, `Ongoing`,
  `PrepareCommit`, `PrepareAbort`, `CompleteCommit`, `CompleteAbort`.
  `producerId` and `producerEpoch` are the id's current ones (after a fence
  or a timeout, the bumped epoch); `transactionTimeoutMs` is the last
  `initProducerId`'s.
- `transactionStartTimeMs` is epoch ms when the first partition or group of
  the current (or last) transaction was added, `-1` after `initProducerId`
  until one is.
- `topics`: the partitions of the open transaction, also while it is being
  written to the simulator (Prepare*), and none once it completed. A group
  added with `addOffsetsToTxn` adds its `__consumer_offsets` partition, as
  Kafka does: the absolute Java `String.hashCode()` of the group id modulo
  50 (`offsets.topic.num.partitions`).
- Real clients' transactional ids only: the playground's own transactional
  producers are not described.

### `listTransactions`

Request body:
`{"stateFilters":[],"producerIdFilters":[],"durationFilterMs":-1,"transactionalIdPattern":null}`
(`durationFilterMs` v1+, `-1` before; `transactionalIdPattern` v2+, `null`
before).

Response body:
`{"error":0,"unknownStateFilters":[],"transactionStates":[{"transactionalId":"tx-1","producerId":4001,"transactionState":"Ongoing"}]}`

- Each broker lists the transactional ids it coordinates, as Kafka does;
  admin clients ask every broker and merge.
- Filters, as Kafka 4.4's transaction coordinator applies them (an empty one
  keeps everything): `stateFilters` are exact state names, and a name that is
  no state goes to `unknownStateFilters` and matches nothing;
  `producerIdFilters` the current producer ids; `durationFilterMs >= 0`
  keeps the ids whose `now - transactionStartTimeMs` is above it (Kafka
  compares the start time `-1` the same way, so an id with no transaction
  yet passes); `transactionalIdPattern` is a regular expression the whole id
  must match. An invalid pattern is `error: 128` INVALID_REGULAR_EXPRESSION
  with no states.
- On a host timeout or no host the bridge answers `15` with no states, and
  every described id `15`.

### `describeProducers`

Request body: `{"topics":[{"name":"orders","partitions":[0,1]}]}`

Response body:

```json
{"topics":[{"name":"orders","partitions":[{"partition":0,"error":0,"activeProducers":[
  {"producerId":4001,"producerEpoch":0,"lastSequence":9,"lastTimestamp":1795500001200,
   "coordinatorEpoch":-1,"currentTxnStartOffset":17}]}]}]}
```

- Any replica of a partition answers, as a Kafka broker reads its local log:
  another node is `error: 6`, an unknown topic or partition `3`.
- `activeProducers`: the real clients' idempotent and transactional producers
  that wrote to the partition in the page session, as Kafka's producer state
  keeps them: `producerEpoch` the newest epoch seen there (a batch's or a
  marker's), `lastSequence` the last batch's last sequence (`-1` after a
  marker of a newer epoch), `lastTimestamp` epoch ms when that batch landed,
  `coordinatorEpoch` `-1` until a marker was written for the producer there,
  then `0`, and `currentTxnStartOffset` the first offset of its open
  transaction there (which holds the LSO), else `-1`. An open transaction the
  host has no producer state for is listed from the partition, with
  `lastSequence: -1`.
- The playground's own producers are not listed.
- A partition the host left out, or every partition on a host timeout or no
  host: `7`, from the bridge.

### `writeTxnMarkers`

Request body:

```json
{"markers":[{"producerId":4001,"producerEpoch":0,"committed":false,"coordinatorEpoch":0,
  "transactionVersion":0,"topics":[{"name":"orders","partitions":[0]}]}]}
```

(`transactionVersion` v2+, `0` before.)

Response body, the markers in the request's order:
`{"markers":[{"producerId":4001,"topics":[{"name":"orders","partitions":[{"partition":0,"error":0}]}]}]}`

- An admin client's marker (Kafka's `Admin.abortTransaction`, which
  `kafka-transactions.sh abort` sends): it ends the producer's open
  transaction on the partition behind the transaction coordinator, as Kafka's
  partition leader does. `committed: false` marks its records aborted, `true`
  keeps them; either way the transaction leaves the partition and the LSO
  moves on. The coordinator's state is not touched, as in Kafka. With no open
  transaction of the producer there the answer is `0` and nothing changes (a
  Kafka marker takes an offset; the simulator's take none).
- Only the partition's leader writes markers: another node is `6`, as is a
  partition with no live leader; an unknown one `3`; an ISR below the
  topic's `min.insync.replicas` `19` (markers are written with acks=all).
- `47` INVALID_PRODUCER_EPOCH: `producerEpoch` below the producer's epoch on
  the partition (with `transactionVersion` 2 or more: not above it, unless
  that epoch's transaction there has already ended). `52`
  TRANSACTION_COORDINATOR_FENCED: `coordinatorEpoch` below the last one
  written for the producer there.
- A change goes into the history: while the playground cannot advance, the
  request waits for the first tick that can, as `deleteRecords`.
- A partition the host left out, or every partition on a host timeout or no
  host: `7`, from the bridge.

### ACLs (DescribeAcls, CreateAcls, DeleteAcls)

Not relayed: the bridge's listeners have no authorizer, so the bridge
answers these itself, as Kafka 4.4.0's `AclApis` does with no authorizer:
DescribeAcls `error: 54` with "No Authorizer is configured on the broker",
CreateAcls and DeleteAcls `54` with "No Authorizer is configured." for every
creation or filter. The playground's own authorization (free play's ACL
toggle, the ACL scenarios) governs simulated clients only and is not
exposed here.

### Features

The bridge's own `ApiVersions` answer (v3+) reports the feature
`metadata.version`: supported 7 to 31, finalized at 31 (4.4-IV0), the
modeled Kafka 4.4.0, as a 4.4.0 broker does. Admin tools read the cluster's
Kafka version from it.

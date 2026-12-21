package brokersrv

import "github.com/twmb/franz-go/pkg/kmsg"

// TableEntry is one advertised API key with its supported version range.
type TableEntry struct {
	Key, Min, Max int16
	// AdvertiseLower makes ApiVersions report AdvertisedMin (below Min) as
	// the key's minimum while only Min and up are relayed: Produce's
	// KAFKA-18659 quirk, as a served table's advertisedMin asks (see
	// apitables.go for what a version in [AdvertisedMin, Min) gets).
	AdvertiseLower bool
	AdvertisedMin  int16
}

// advertisedMin is the minimum ApiVersions reports for the key.
func (e TableEntry) advertisedMin() int16 {
	if e.AdvertiseLower && e.AdvertisedMin < e.Min {
		return e.AdvertisedMin
	}
	return e.Min
}

// apiTable is the only place the Kafka API surface is defined (R3: one
// static table for the baseline kafka-4.4-stable). A host may serve its own
// table instead (apitables.go), cut to what this one and relayOnly relay.
//
// Source: apache/kafka tag 4.4.0,
// clients/src/main/resources/common/message/*Request.json "validVersions":
// ProduceRequest 3-13, FetchRequest 4-18, ListOffsetsRequest 1-11,
// MetadataRequest 0-13, ApiVersionsRequest 0-5 (the minima are the floors
// left after KIP-896 removed the old versions); M1 keys: InitProducerId 0-6,
// FindCoordinator 0-6, JoinGroup 0-9, SyncGroup 0-5, Heartbeat 0-4,
// LeaveGroup 0-5, OffsetCommit 2-10, OffsetFetch 1-10, CreateTopics 2-7,
// DescribeConfigs 1-4, DescribeCluster 0-2; protocol v3 keys: DescribeGroups
// 0-6, ListGroups 0-5, ConsumerGroupDescribe 0-1, DescribeLogDirs 1-5,
// DescribeQuorum 0-2, IncrementalAlterConfigs 0-1, AlterConfigs 0-2,
// CreatePartitions 0-3, DeleteTopics 1-6, DeleteGroups 0-3, DeleteRecords 0-2,
// DescribeAcls 1-3, CreateAcls 1-3, DeleteAcls 1-3; protocol v4 transaction
// keys: AddPartitionsToTxn 0-5, AddOffsetsToTxn 0-4, EndTxn 0-5,
// TxnOffsetCommit 0-5; protocol v4 KIP-848 key: ConsumerGroupHeartbeat 0-1;
// protocol v4 transaction listing keys: DescribeTransactions 0,
// ListTransactions 0-2 (v1 DurationFilter, KIP-994; v2
// TransactionalIdPattern, KIP-1152); protocol v4 hanging transaction keys:
// DescribeProducers 0 and WriteTxnMarkers 1-2 (version 0 was removed in Kafka
// 4.0; v2 adds the marker's TransactionVersion, KIP-1228).
//
// Max = min(Kafka 4.4.0 max, MaxVersion that kmsg v1.15.1 encodes). They agree
// for every key except InitProducerId, where Kafka 4.4.0 allows 6 but kmsg
// v1.15.1 encodes only 5, so its Max is 5. The transaction keys stop below
// both (next paragraph).
//
// Transactions run at the transaction version the host's setup finalizes
// (the cluster message's transactionVersion; maxFor and the features below).
// At version 1 (KIP-98 with KIP-890 part 1, and every setup that does not
// say 2) the transaction.version feature is not reported and the versions
// only part 2 uses stay out: EndTxn v5 bumps the epoch on every transaction
// and TxnOffsetCommit v5 is used only with transaction version 2 (the Java
// client and franz-go both cap it at 4 without it). At version 2 (KIP-890
// part 2) the feature is finalized at 2 and EndTxn and TxnOffsetCommit go up
// to v5; Produce v12 adds its partition to the transaction. AddPartitionsToTxn
// v4+ is broker to broker either way ("Versions 3 and below will be
// exclusively used by clients"). So: AddPartitionsToTxn 0-3, EndTxn and
// TxnOffsetCommit 0-4, or 0-5 at version 2.
//
// Keys: 0 Produce, 1 Fetch, 2 ListOffsets, 3 Metadata, 18 ApiVersions,
// 22 InitProducerId, 10 FindCoordinator, 11 JoinGroup, 14 SyncGroup,
// 12 Heartbeat, 13 LeaveGroup, 8 OffsetCommit, 9 OffsetFetch,
// 19 CreateTopics, 32 DescribeConfigs, 60 DescribeCluster, 15 DescribeGroups,
// 16 ListGroups, 69 ConsumerGroupDescribe, 35 DescribeLogDirs, 55 DescribeQuorum,
// 44 IncrementalAlterConfigs, 33 AlterConfigs, 37 CreatePartitions,
// 20 DeleteTopics, 42 DeleteGroups, 21 DeleteRecords, 29 DescribeAcls,
// 30 CreateAcls, 31 DeleteAcls, 24 AddPartitionsToTxn, 25 AddOffsetsToTxn,
// 26 EndTxn, 28 TxnOffsetCommit, 68 ConsumerGroupHeartbeat,
// 65 DescribeTransactions, 66 ListTransactions, 61 DescribeProducers,
// 27 WriteTxnMarkers.
//
// Produce is advertised from v0 and accepted from v3, as Kafka 4.4.0 does
// (KAFKA-18659): ProduceRequest.json has "validVersions": "3-13" with "Due to
// a bug in librdkafka, these versions have to be included in the api
// versions response (see KAFKA-18659), but are rejected otherwise.";
// ApiKeys.java sets PRODUCE_API_VERSIONS_RESPONSE_MIN_VERSION = 0, which
// toApiVersion reports for PRODUCE on the broker (client) listener. A v0-v2
// request fails RequestContext.parseRequest (InvalidRequestException) and
// SocketServer's processChannelException closes the connection, whatever
// its acks; so does the bridge (conn.prepare).
//
// Keys 61 and 27 are for kafka-transactions.sh find-hanging and abort: Kafka
// lists both on its client listener ("listeners": ["broker"]), and the admin
// client's abortTransaction sends WriteTxnMarkers to the partition leader,
// as the transaction coordinator does.
//
// Key 68 is advertised always, as Kafka 4.x does with its default
// group.coordinator.rebalance.protocols (classic,consumer): a client uses it
// only when it asks for the consumer protocol (Java group.protocol=consumer,
// franz-go ServerSideBalancer). A setup whose real implementation lacks
// KIP-848 answers the first heartbeat 35 UNSUPPORTED_VERSION from the host.
var apiTable = []TableEntry{
	{Key: 0, Min: 3, Max: 13, AdvertiseLower: true, AdvertisedMin: 0}, // KAFKA-18659, above
	{Key: 1, Min: 4, Max: 18},
	{Key: 2, Min: 1, Max: 11},
	{Key: 3, Min: 0, Max: 13},
	{Key: 18, Min: 0, Max: 5},
	{Key: 22, Min: 0, Max: 5},
	{Key: 10, Min: 0, Max: 6},
	{Key: 11, Min: 0, Max: 9},
	{Key: 14, Min: 0, Max: 5},
	{Key: 12, Min: 0, Max: 4},
	{Key: 13, Min: 0, Max: 5},
	{Key: 8, Min: 2, Max: 10},
	{Key: 9, Min: 1, Max: 10},
	{Key: 19, Min: 2, Max: 7},
	{Key: 32, Min: 1, Max: 4},
	{Key: 60, Min: 0, Max: 2},
	{Key: 15, Min: 0, Max: 6},
	{Key: 16, Min: 0, Max: 5},
	{Key: 69, Min: 0, Max: 1},
	{Key: 35, Min: 1, Max: 5},
	{Key: 55, Min: 0, Max: 2},
	{Key: 44, Min: 0, Max: 1},
	{Key: 33, Min: 0, Max: 2},
	{Key: 37, Min: 0, Max: 3},
	{Key: 20, Min: 1, Max: 6},
	{Key: 42, Min: 0, Max: 3},
	{Key: 21, Min: 0, Max: 2},
	{Key: 29, Min: 1, Max: 3},
	{Key: 30, Min: 1, Max: 3},
	{Key: 31, Min: 1, Max: 3},
	// Protocol v4: transactions (transaction version 1, see above).
	{Key: 24, Min: 0, Max: 3},
	{Key: 25, Min: 0, Max: 4},
	{Key: 26, Min: 0, Max: 4},
	{Key: 28, Min: 0, Max: 4},
	// protocol v4: KIP-848 consumer groups
	{Key: 68, Min: 0, Max: 1},
	// Protocol v4: the transaction coordinator's state, for
	// kafka-transactions.sh list/describe and admin UIs.
	{Key: 65, Min: 0, Max: 0},
	{Key: 66, Min: 0, Max: 2},
	// Protocol v4: hanging transactions, for kafka-transactions.sh
	// find-hanging and abort.
	{Key: 61, Min: 0, Max: 0},
	{Key: 27, Min: 1, Max: 2},
}

// Features, as a Kafka 4.4.0 broker reports them in ApiVersions v3+ (the
// admin client's describeFeatures, which admin UIs read the cluster's Kafka
// version from). metadata.version 31 is 4.4-IV0 (MetadataVersion.IBP_4_4_IV0
// in apache/kafka 4.4.0); the supported floor 7 is 3.3-IV3, the oldest
// metadata version Kafka 4.x runs. Finalized at the modeled version.
const (
	metadataVersionFeature = "metadata.version"
	metadataVersionMin     = 7
	metadataVersionLevel   = 31
)

// transaction.version (KIP-890 part 2), as Kafka 4.4.0 reports it
// (TransactionVersion: TV_0 to TV_2, TV_2 the latest production level).
// A setup at level 2 finalizes it there, and clients take the part 2 flow:
// the Java client and franz-go switch on the finalized level alone
// (TransactionManager.isTransactionV2Enabled, kgo supportsKIP890p2), so
// EndTxn and TxnOffsetCommit are advertised up to v5 only then; a setup at
// level 1 or none keeps v4, as a broker without part 2 (AutoMQ 1.7.4 stops
// EndTxn at v4, Redpanda v26.2.2 at v3).
const (
	transactionVersionFeature = "transaction.version"
	transactionVersionMax     = 2
	endTxnKey                 = 26
	txnOffsetCommitKey        = 28
	txnPart2Max               = 5
)

// featureLevels is the host's setup as ApiVersions reports it.
type featureLevels struct {
	txnVersion int16
	epoch      int64
	// apis is the host's served API table (the cluster message's apis,
	// apitables.go); nil is the Kafka 4.4 table above.
	apis *apiSet
}

// entries is the advertised table under f, in the order ApiVersions lists it.
func (f featureLevels) entries() []TableEntry {
	if f.apis != nil {
		return f.apis.entries
	}
	return apiTable
}

// served reports whether a host's served table replaces the Kafka table.
func (f featureLevels) served() bool { return f.apis != nil }

// reportsFeatures reports whether ApiVersions v3+ carries the bridge's
// features: the Kafka table always does, a served table unless it says
// "features": false.
func (f featureLevels) reportsFeatures() bool { return f.apis == nil || f.apis.features }

// frameLimit is the largest request frame accepted; larger closes the conn.
func (f featureLevels) frameLimit() int32 {
	if f.apis != nil {
		return f.apis.maxFrame
	}
	return maxFrame
}

// maxFor is a key's advertised maximum under the setup's features. A served
// table's maxima are the host's (capped by what the bridge relays), so the
// transaction version moves only the Kafka table's.
func maxFor(e TableEntry, f featureLevels) int16 {
	if !f.served() && f.txnVersion >= 2 && (e.Key == endTxnKey || e.Key == txnOffsetCommitKey) {
		return txnPart2Max
	}
	return e.Max
}

const apiVersionsKey int16 = 18

// Table returns a copy of the Kafka 4.4 table, the one advertised while the
// host serves no table of its own.
func Table() []TableEntry { return append([]TableEntry(nil), apiTable...) }

// lookupAPI finds a key in the table advertised under f.
func lookupAPI(key int16, f featureLevels) (TableEntry, bool) {
	for _, e := range f.entries() {
		if e.Key == key {
			return e, true
		}
	}
	return TableEntry{}, false
}

// apiVersionsResponse builds the response body. A request version above our
// maximum gets the v0 encoding with error 35 (UNSUPPORTED_VERSION), as Kafka
// does.
func apiVersionsResponse(reqVersion int16, f featureLevels) []byte {
	e, _ := lookupAPI(apiVersionsKey, f)
	resp := kmsg.NewPtrApiVersionsResponse()
	resp.Version = reqVersion
	if reqVersion > e.Max {
		resp.Version = 0
		resp.ErrorCode = 35
	}
	for _, t := range f.entries() {
		k := kmsg.NewApiVersionsResponseApiKey()
		k.ApiKey = t.Key
		k.MinVersion = t.advertisedMin()
		k.MaxVersion = maxFor(t, f)
		resp.ApiKeys = append(resp.ApiKeys, k)
	}
	// A served table with "features": false reports none, and no
	// FinalizedFeaturesEpoch (kmsg leaves the -1 default out), as the Iggy
	// gateway's encode_response sets only the error code and the key rows.
	if resp.ErrorCode == 0 && resp.Version >= 3 && f.reportsFeatures() {
		sf := kmsg.NewApiVersionsResponseSupportedFeature()
		sf.Name, sf.MinVersion, sf.MaxVersion = metadataVersionFeature, metadataVersionMin, metadataVersionLevel
		resp.SupportedFeatures = append(resp.SupportedFeatures, sf)
		ff := kmsg.NewApiVersionsResponseFinalizedFeature()
		ff.Name, ff.MinVersionLevel, ff.MaxVersionLevel = metadataVersionFeature, metadataVersionLevel, metadataVersionLevel
		resp.FinalizedFeatures = append(resp.FinalizedFeatures, ff)
		resp.FinalizedFeaturesEpoch = f.epoch
		if f.txnVersion >= 2 {
			// Kafka leaves supported features with a minimum of 0 out of
			// ApiVersions below v4 (ApiVersionsResponse.java).
			if resp.Version >= 4 {
				ts := kmsg.NewApiVersionsResponseSupportedFeature()
				ts.Name, ts.MinVersion, ts.MaxVersion = transactionVersionFeature, 0, transactionVersionMax
				resp.SupportedFeatures = append(resp.SupportedFeatures, ts)
			}
			tf := kmsg.NewApiVersionsResponseFinalizedFeature()
			tf.Name, tf.MinVersionLevel, tf.MaxVersionLevel = transactionVersionFeature, f.txnVersion, f.txnVersion
			resp.FinalizedFeatures = append(resp.FinalizedFeatures, tf)
		}
	}
	return resp.AppendTo(nil)
}

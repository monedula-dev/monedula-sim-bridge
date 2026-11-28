package hostlink

import "encoding/json"

// ProtocolVersion is the wire bridge protocol version a host's hello must
// carry (docs/protocol-v4.md). A hello with any other version is refused.
const ProtocolVersion = 4

// TablesProtocolVersion is the version the bridge pairs at when the host's
// hello offers it as maxProtocolVersion and the bridge serves tables:
// version 5 adds the tables.* messages (docs/protocol-v5.md); every Kafka
// message is as in 4. A host without maxProtocolVersion pairs at 4, exactly
// as before, and is never sent or expected to send anything new.
const TablesProtocolVersion = 5

// Message type names.
const (
	TypeHello      = "hello"
	TypeWelcome    = "welcome"
	TypeRefused    = "refused"
	TypeCluster    = "cluster"
	TypeConnOpen   = "conn.open"
	TypeConnClient = "conn.client"
	TypeConnClose  = "conn.close"
	TypeTick       = "tick"
	TypeRequest    = "request"
	TypeResponse   = "response"
	// TypeLightningTables is the host's list of topics with a Lightning
	// Table (protocol v5, additive).
	TypeLightningTables = "lightning.tables"
	// APILightningQuery is the request api of a statement sent to the
	// bridge's Lightning query API (protocol v5, additive).
	APILightningQuery = "lightning.query"
)

// Refusal reasons.
const (
	ReasonToken   = "token"
	ReasonVersion = "version"
)

// Envelope reads the type field of any message before full decoding.
type Envelope struct {
	Type string `json:"type"`
}

// HelloMessage is the first message from the host.
type HelloMessage struct {
	Type            string `json:"type"`
	ProtocolVersion int    `json:"protocolVersion"`
	Token           string `json:"token"`
	KafkaBaseline   string `json:"kafkaBaseline"`
	// MaxProtocolVersion is the highest version the host can speak
	// (protocolVersion stays 4); 5 offers tables. Absent from older hosts.
	MaxProtocolVersion int `json:"maxProtocolVersion,omitempty"`
}

// WelcomeMessage answers a successful hello.
type WelcomeMessage struct {
	Type            string `json:"type"`
	ProtocolVersion int    `json:"protocolVersion"`
	BridgeVersion   string `json:"bridgeVersion"`
	BasePort        int    `json:"basePort"`
	// TickMs is the tick interval: the sim time one tick stands for. A host
	// that does not read it steps 1200 ms per tick, the default.
	TickMs int `json:"tickMs"`
	// ControlBatches tells the host that this bridge encodes a fetch record's
	// control field as a control batch (protocol v4, transaction markers).
	// A host that does not read it sends no markers.
	ControlBatches bool `json:"controlBatches"`
	// Tables tells the host that this bridge serves tables (protocol v5,
	// negotiated through hello.maxProtocolVersion): a host sends no tables.*
	// message to a bridge that does not say so. Absent at version 4.
	Tables bool `json:"tables,omitempty"`
	// Lightning tells the host that this bridge serves Confluent Lightning
	// Tables' query API (protocol v5, additive; only beside Tables): the
	// host then sends lightning.tables and answers lightning.query
	// requests. Absent otherwise.
	Lightning bool `json:"lightning,omitempty"`
}

// RefusedMessage answers a hello with a wrong token or version.
type RefusedMessage struct {
	Type   string `json:"type"`
	Reason string `json:"reason"`
}

// Broker is one entry of a cluster message.
type Broker struct {
	ID     string `json:"id"`
	NodeID int    `json:"nodeId"`
	Alive  bool   `json:"alive"`
}

// ClusterMessage is the host's view of the brokers.
type ClusterMessage struct {
	Type         string   `json:"type"`
	Brokers      []Broker `json:"brokers"`
	ControllerID int      `json:"controllerId"`
	// TransactionVersion is the transaction.version the served setup
	// finalizes (protocol v4): 2 makes ApiVersions report the feature at
	// level 2 with EndTxn and TxnOffsetCommit up to v5 (KIP-890 part 2).
	// Absent or below 2: transaction version 1, as before.
	TransactionVersion int `json:"transactionVersion"`
	// Topics are every served topic with its topic id (protocol v4). A
	// topic deleted and created again has a new id, so the relay drops the
	// ids it learned of topics that are gone or recreated. Nil from an
	// older host: the relay learns ids from metadata answers only.
	Topics []TopicID `json:"topics"`
}

// TopicID is a topic's name and id, as the cluster message lists them.
type TopicID struct {
	Name    string `json:"name"`
	TopicID string `json:"topicId"`
}

// ConnOpenMessage tells the host a client connected.
type ConnOpenMessage struct {
	Type   string `json:"type"`
	ConnID string `json:"connId"`
	NodeID int    `json:"nodeId"`
}

// ConnClientMessage reports a client's id and software.
type ConnClientMessage struct {
	Type            string `json:"type"`
	ConnID          string `json:"connId"`
	ClientID        string `json:"clientId"`
	SoftwareName    string `json:"softwareName"`
	SoftwareVersion string `json:"softwareVersion"`
}

// ConnCloseMessage tells the host a client connection closed.
type ConnCloseMessage struct {
	Type   string `json:"type"`
	ConnID string `json:"connId"`
}

// TickMessage advances the simulation one step.
type TickMessage struct {
	Type string `json:"type"`
	Seq  int64  `json:"seq"`
}

// RequestMessage is a Kafka request relayed to the host. The Link assigns Type
// and ID; callers fill the other fields.
type RequestMessage struct {
	Type           string          `json:"type"`
	ID             int64           `json:"id"`
	ConnID         string          `json:"connId"`
	NodeID         int             `json:"nodeId"`
	API            string          `json:"api"`
	APIVersion     int             `json:"apiVersion"`
	ClientID       string          `json:"clientId"`
	ExpectResponse bool            `json:"expectResponse"`
	Body           json.RawMessage `json:"body"`
}

// ResponseMessage is the host's answer to a request.
type ResponseMessage struct {
	Type string          `json:"type"`
	ID   int64           `json:"id"`
	Body json.RawMessage `json:"body"`
}

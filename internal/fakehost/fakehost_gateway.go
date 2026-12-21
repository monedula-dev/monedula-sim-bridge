package fakehost

import (
	"context"
	"encoding/json"

	"github.com/twmb/franz-go/pkg/kmsg"
)

// Gateway mode: the host serves Apache Iggy's Kafka gateway 0.2.0 as the
// website's playground does (its design spec,
// docs/superpowers/specs/2026-12-19-iggy-gateway-bridge-design.md): one node,
// nodeId 1, every partition's leader and only replica; the gateway's API
// table in the cluster message once the welcome says apiTables
// (docs/protocol-v5.md, "API tables"); FindCoordinator key type 1 answered
// 53 and InitProducerId with a transactional id 35, as the gateway refuses
// transactions; offsetDelete answered. Everything else is as in the default
// mode.

const (
	errTxnIDAuthFailed = 53
	errGroupIDNotFound = 69
	errGroupSubscribed = 86
)

// gatewayKeys is the gateway 0.2.0 table, key: min-max (apache/iggy
// kafka-gateway-0.2.0, gateways/kafka/src/protocol/api.rs SUPPORTED_RANGES);
// Produce is advertised from v0 (KAFKA-18659).
var gatewayKeys = [][3]int16{
	{0, 3, 9}, {1, 4, 12}, {2, 1, 7}, {3, 0, 9}, {8, 2, 9}, {9, 1, 9}, {10, 0, 4},
	{11, 0, 9}, {12, 0, 4}, {13, 0, 5}, {14, 0, 5}, {15, 0, 6}, {16, 0, 5}, {18, 0, 3},
	{19, 2, 5}, {20, 1, 5}, {22, 0, 5}, {32, 1, 4}, {33, 0, 2}, {37, 0, 3}, {42, 0, 2},
	{44, 0, 1}, {47, 0, 0}, {60, 0, 2},
}

// GatewayAPIs is the cluster message's apis for the gateway 0.2.0, as the
// website's host sends it.
func GatewayAPIs() map[string]any {
	keys := make([]map[string]any, 0, len(gatewayKeys))
	for _, k := range gatewayKeys {
		row := map[string]any{"key": k[0], "min": k[1], "max": k[2]}
		if k[0] == 0 {
			row["advertisedMin"] = 0
		}
		keys = append(keys, row)
	}
	return map[string]any{"name": "iggy-kafka-gateway-0.2.0", "features": false, "maxFrameBytes": 8 << 20, "keys": keys}
}

// DialGateway is Dial in gateway mode: the hello offers apiTables (and
// maxProtocolVersion 5, as the playground does) and the cluster message lists
// one node, with the gateway's table when the welcome says apiTables.
func DialGateway(ctx context.Context, wsAddr, code string) (*Host, error) {
	return dial(ctx, wsAddr, code, 5, true)
}

// APITables reports whether the welcome said apiTables.
func (h *Host) APITables() bool { return h.apiTables }

// subscribed reports whether a member of g subscribes to topic: a consumer
// group's subscription, or a classic member's ConsumerMemberMetadata.
func subscribed(g *group, topic string) bool {
	if g.consumer {
		for _, t := range g.subscribed {
			if t == topic {
				return true
			}
		}
		return false
	}
	for _, m := range g.members {
		md := kmsg.NewConsumerMemberMetadata()
		if md.ReadFrom(m.metadata) != nil {
			continue
		}
		for _, t := range md.Topics {
			if t == topic {
				return true
			}
		}
	}
	return false
}

// ---------- offsetDelete ----------

func (h *Host) offsetDelete(nodeID int, raw json.RawMessage) (any, error) {
	var req struct {
		Group  string `json:"group"`
		Topics []struct {
			Name       string  `json:"name"`
			Partitions []int32 `json:"partitions"`
		} `json:"topics"`
	}
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	type partOut struct {
		Partition int32 `json:"partition"`
		Error     int   `json:"error"`
	}
	type topicOut struct {
		Name       string    `json:"name"`
		Partitions []partOut `json:"partitions"`
	}
	fail := func(code int) map[string]any { return map[string]any{"error": code, "topics": []topicOut{}} }
	switch node := h.coordinator(req.Group); {
	case node < 0:
		return fail(errCoordinatorUnavailable), nil
	case node != nodeID:
		return fail(errNotCoordinator), nil
	}
	g := h.groups[req.Group]
	if g == nil || (len(g.members) == 0 && len(g.offsets) == 0) {
		return fail(errGroupIDNotFound), nil
	}
	out := []topicOut{}
	for _, t := range req.Topics {
		to := topicOut{Name: t.Name, Partitions: []partOut{}}
		tp, known := h.topics[t.Name]
		sub := subscribed(g, t.Name)
		for _, p := range t.Partitions {
			code := errNone
			switch {
			case !known || p < 0 || int(p) >= len(tp.parts):
				code = errUnknownTopic
			case sub:
				code = errGroupSubscribed
			default:
				delete(g.offsets[t.Name], p)
				if len(g.offsets[t.Name]) == 0 {
					delete(g.offsets, t.Name)
				}
			}
			to.Partitions = append(to.Partitions, partOut{Partition: p, Error: code})
		}
		out = append(out, to)
	}
	return map[string]any{"error": errNone, "topics": out}, nil
}

package relay

import (
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Group listing APIs (docs/protocol-v4.md): ListGroups and DescribeGroups,
// which admin tools (Kafbat UI, Kpow, kafka-consumer-groups.sh) need before
// they show anything. On a host timeout or no host the error code is 15
// COORDINATOR_NOT_AVAILABLE, which admin clients retry.

// ---------- ListGroups ----------

type listGroupsBody struct {
	StatesFilter []string `json:"statesFilter"`
	TypesFilter  []string `json:"typesFilter"`
}

type listGroupsAnswer struct {
	hostError
	Groups []struct {
		GroupID      string `json:"groupId"`
		ProtocolType string `json:"protocolType"`
		GroupState   string `json:"groupState"`
		GroupType    string `json:"groupType"`
	} `json:"groups"`
}

// nonNilStrings keeps an absent filter an empty JSON array.
func nonNilStrings(v []string) []string {
	if v == nil {
		return []string{}
	}
	return v
}

func (r *Relay) listGroups(h *hostCall, body []byte) ([]byte, bool, error) {
	req := kmsg.NewPtrListGroupsRequest()
	if err := h.read(req, body); err != nil {
		return nil, false, err
	}
	var ans listGroupsAnswer
	ok, err := h.ask("listGroups", defaultTimeout, listGroupsBody{nonNilStrings(req.StatesFilter), nonNilStrings(req.TypesFilter)}, &ans)
	if err != nil {
		return nil, false, err
	}
	if !ok {
		ans = listGroupsAnswer{hostError: hostError{Error: errCoordinatorNotAvailable}}
	}
	logDropped(ans.hostError, "listGroups", "node %d", h.conn.NodeID)
	resp := newResponse(h, kmsg.NewPtrListGroupsResponse())
	resp.ErrorCode = ans.Error
	for _, g := range ans.Groups {
		rg := kmsg.NewListGroupsResponseGroup()
		rg.Group, rg.ProtocolType, rg.GroupState, rg.GroupType = g.GroupID, g.ProtocolType, g.GroupState, g.GroupType
		resp.Groups = append(resp.Groups, rg)
	}
	return reply(resp)
}

// ---------- DescribeGroups ----------

type describeGroupsBody struct {
	Groups []string `json:"groups"`
}

type describedMember struct {
	MemberID        string  `json:"memberId"`
	GroupInstanceID *string `json:"groupInstanceId"`
	ClientID        string  `json:"clientId"`
	ClientHost      string  `json:"clientHost"`
	// base64 in the JSON ("" = no bytes), decoded by encoding/json.
	MemberMetadata   []byte `json:"memberMetadata"`
	MemberAssignment []byte `json:"memberAssignment"`
}

type describedGroup struct {
	hostError
	GroupID      string            `json:"groupId"`
	GroupState   string            `json:"groupState"`
	ProtocolType string            `json:"protocolType"`
	ProtocolData string            `json:"protocolData"`
	Members      []describedMember `json:"members"`
}

type describeGroupsAnswer struct {
	Groups []describedGroup `json:"groups"`
}

func (r *Relay) describeGroups(h *hostCall, body []byte) ([]byte, bool, error) {
	req := kmsg.NewPtrDescribeGroupsRequest()
	if err := h.read(req, body); err != nil {
		return nil, false, err
	}
	var ans describeGroupsAnswer
	ok, err := h.ask("describeGroups", defaultTimeout, describeGroupsBody{nonNilStrings(req.Groups)}, &ans)
	if err != nil {
		return nil, false, err
	}
	answered := map[string]describedGroup{}
	if ok {
		for _, g := range ans.Groups {
			answered[g.GroupID] = g
		}
	}
	resp := newResponse(h, kmsg.NewPtrDescribeGroupsResponse())
	for _, id := range req.Groups {
		rg := kmsg.NewDescribeGroupsResponseGroup()
		rg.Group = id
		g, found := answered[id]
		if !found {
			// Timeout, no host, or the host left it out.
			rg.ErrorCode = errCoordinatorNotAvailable
			resp.Groups = append(resp.Groups, rg)
			continue
		}
		if h.version < 6 {
			logDropped(g.hostError, "describeGroups", "%s", id)
		}
		rg.ErrorCode, rg.ErrorMessage = g.Error, g.Message
		rg.State, rg.ProtocolType, rg.Protocol = g.GroupState, g.ProtocolType, g.ProtocolData
		for _, m := range g.Members {
			rm := kmsg.NewDescribeGroupsResponseGroupMember()
			rm.MemberID, rm.InstanceID, rm.ClientID, rm.ClientHost = m.MemberID, m.GroupInstanceID, m.ClientID, m.ClientHost
			rm.ProtocolMetadata, rm.MemberAssignment = nonNilBytes(m.MemberMetadata), nonNilBytes(m.MemberAssignment)
			rg.Members = append(rg.Members, rm)
		}
		resp.Groups = append(resp.Groups, rg)
	}
	return reply(resp)
}

func nonNilBytes(b []byte) []byte {
	if b == nil {
		return []byte{}
	}
	return b
}

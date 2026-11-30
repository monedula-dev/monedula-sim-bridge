package relay

import (
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Topic and cluster admin APIs (docs/protocol-v4.md). On a host timeout or no
// host each topic or resource, or the cluster answer, gets 7
// REQUEST_TIMED_OUT.

// ---------- CreateTopics ----------

type createConfigBody struct {
	Name  string  `json:"name"`
	Value *string `json:"value"`
}

type createTopicBody struct {
	Name              string             `json:"name"`
	NumPartitions     int32              `json:"numPartitions"`
	ReplicationFactor int16              `json:"replicationFactor"`
	Configs           []createConfigBody `json:"configs"`
}

type createTopicsBody struct {
	TimeoutMs    int32             `json:"timeoutMs"`
	ValidateOnly bool              `json:"validateOnly"`
	Topics       []createTopicBody `json:"topics"`
}

type createTopicAnswer struct {
	Name string `json:"name"`
	hostError
	TopicID           string `json:"topicId"`
	NumPartitions     int32  `json:"numPartitions"`
	ReplicationFactor int16  `json:"replicationFactor"`
}

func (r *Relay) createTopics(h *hostCall, body []byte) ([]byte, bool, error) {
	req := kmsg.NewPtrCreateTopicsRequest()
	if err := h.read(req, body); err != nil {
		return nil, false, err
	}
	// Explicit replica assignments are not modelled; the counts stand.
	out := createTopicsBody{TimeoutMs: req.TimeoutMillis, ValidateOnly: req.ValidateOnly, Topics: []createTopicBody{}}
	for _, t := range req.Topics {
		tb := createTopicBody{Name: t.Topic, NumPartitions: t.NumPartitions, ReplicationFactor: t.ReplicationFactor, Configs: []createConfigBody{}}
		for _, c := range t.Configs {
			tb.Configs = append(tb.Configs, createConfigBody{Name: c.Name, Value: c.Value})
		}
		out.Topics = append(out.Topics, tb)
	}
	var ans struct {
		Topics []createTopicAnswer `json:"topics"`
	}
	ok, err := h.ask("createTopics", defaultTimeout, out, &ans)
	if err != nil {
		return nil, false, err
	}
	answered := map[string]createTopicAnswer{}
	if ok {
		for _, at := range ans.Topics {
			answered[at.Name] = at
		}
	}

	resp := newResponse(h, kmsg.NewPtrCreateTopicsResponse())
	for _, t := range req.Topics {
		rt := kmsg.NewCreateTopicsResponseTopic()
		rt.Topic = t.Topic
		a, found := answered[t.Topic]
		if !found { // timeout, no host, or the host left it out
			rt.ErrorCode = errRequestTimedOut
			resp.Topics = append(resp.Topics, rt)
			continue
		}
		rt.ErrorCode, rt.ErrorMessage = a.Error, a.Message
		if h.version == 0 { // the message field is v1+
			logDropped(a.hostError, "createTopics", "%s", t.Topic)
		}
		if a.Error == 0 {
			if id, ok := parseUUID(a.TopicID); ok {
				rt.TopicID = id
				r.learn(t.Topic, id)
			}
			rt.NumPartitions, rt.ReplicationFactor = a.NumPartitions, a.ReplicationFactor
			rt.Configs = []kmsg.CreateTopicsResponseTopicConfig{}
		}
		resp.Topics = append(resp.Topics, rt)
	}
	return reply(resp)
}

// ---------- DescribeConfigs ----------

type describeResourceBody struct {
	Type        int8     `json:"type"`
	Name        string   `json:"name"`
	ConfigNames []string `json:"configNames"` // null = all
}

type describeResourceAnswer struct {
	Type int8   `json:"type"`
	Name string `json:"name"`
	hostError
	Configs []struct {
		Name        string  `json:"name"`
		Value       *string `json:"value"`
		ReadOnly    bool    `json:"readOnly"`
		IsDefault   bool    `json:"isDefault"`
		IsSensitive bool    `json:"isSensitive"`
	} `json:"configs"`
}

type resourceKey struct {
	typ  int8
	name string
}

func (r *Relay) describeConfigs(h *hostCall, body []byte) ([]byte, bool, error) {
	req := kmsg.NewPtrDescribeConfigsRequest()
	if err := h.read(req, body); err != nil {
		return nil, false, err
	}
	out := struct {
		Resources []describeResourceBody `json:"resources"`
	}{Resources: []describeResourceBody{}}
	for _, res := range req.Resources {
		out.Resources = append(out.Resources, describeResourceBody{Type: int8(res.ResourceType), Name: res.ResourceName, ConfigNames: res.ConfigNames})
	}
	var ans struct {
		Resources []describeResourceAnswer `json:"resources"`
	}
	ok, err := h.ask("describeConfigs", defaultTimeout, out, &ans)
	if err != nil {
		return nil, false, err
	}
	answered := map[resourceKey]describeResourceAnswer{}
	if ok {
		for _, a := range ans.Resources {
			answered[resourceKey{a.Type, a.Name}] = a
		}
	}

	resp := newResponse(h, kmsg.NewPtrDescribeConfigsResponse())
	for _, res := range req.Resources {
		rr := kmsg.NewDescribeConfigsResponseResource()
		rr.ResourceType, rr.ResourceName = res.ResourceType, res.ResourceName
		a, found := answered[resourceKey{int8(res.ResourceType), res.ResourceName}]
		if !found { // timeout, no host, or the host left it out
			rr.ErrorCode = errRequestTimedOut
			resp.Resources = append(resp.Resources, rr)
			continue
		}
		rr.ErrorCode, rr.ErrorMessage = a.Error, a.Message
		for _, c := range a.Configs {
			rc := kmsg.NewDescribeConfigsResponseResourceConfig()
			rc.Name, rc.Value, rc.ReadOnly, rc.IsSensitive = c.Name, c.Value, c.ReadOnly, c.IsSensitive
			rc.IsDefault = c.IsDefault // v0 only; v1+ carry the source
			rc.Source = configSource(res.ResourceType, c.IsDefault)
			rc.ConfigSynonyms = []kmsg.DescribeConfigsResponseResourceConfigConfigSynonym{}
			rr.Configs = append(rr.Configs, rc)
		}
		resp.Resources = append(resp.Resources, rr)
	}
	return reply(resp)
}

// configSource maps the contract's isDefault flag to a Kafka config source
// (M1-R6).
func configSource(t kmsg.ConfigResourceType, isDefault bool) kmsg.ConfigSource {
	switch {
	case isDefault:
		return kmsg.ConfigSourceDefaultConfig
	case t == kmsg.ConfigResourceTypeBroker:
		return kmsg.ConfigSourceStaticBrokerConfig
	default:
		return kmsg.ConfigSourceDynamicTopicConfig
	}
}

// ---------- DescribeCluster ----------

type describeClusterAnswer struct {
	hostError
	ClusterID    string `json:"clusterId"`
	ControllerID int32  `json:"controllerId"`
	Brokers      []struct {
		NodeID int32   `json:"nodeId"`
		Host   string  `json:"host"`
		Port   int32   `json:"port"`
		Rack   *string `json:"rack"`
	} `json:"brokers"`
}

func (r *Relay) describeCluster(h *hostCall, body []byte) ([]byte, bool, error) {
	req := kmsg.NewPtrDescribeClusterRequest()
	if err := h.read(req, body); err != nil {
		return nil, false, err
	}
	var ans describeClusterAnswer
	ok, err := h.ask("describeCluster", defaultTimeout, struct{}{}, &ans)
	if err != nil {
		return nil, false, err
	}
	if !ok {
		ans = describeClusterAnswer{hostError: hostError{Error: errRequestTimedOut}, ControllerID: -1}
	}
	resp := newResponse(h, kmsg.NewPtrDescribeClusterResponse())
	resp.EndpointType = req.EndpointType
	resp.ErrorCode, resp.ErrorMessage, resp.ClusterID, resp.ControllerID = ans.Error, ans.Message, ans.ClusterID, ans.ControllerID
	for _, b := range ans.Brokers {
		rb := kmsg.NewDescribeClusterResponseBroker()
		rb.NodeID, rb.Host, rb.Port, rb.Rack = b.NodeID, b.Host, b.Port, b.Rack
		resp.Brokers = append(resp.Brokers, rb)
	}
	return reply(resp)
}

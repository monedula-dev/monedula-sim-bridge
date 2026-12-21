package relay

import (
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Admin writes (docs/protocol-v4.md): IncrementalAlterConfigs and the legacy
// AlterConfigs, CreatePartitions, DeleteTopics, DeleteGroups and OffsetDelete
// (docs/protocol-v5.md, "API tables": relayed only when a served table lists
// it). The host decides and applies them; the bridge only translates. On a
// host timeout or no host every resource, topic or group the host left out
// gets 7 REQUEST_TIMED_OUT (DeleteGroups and OffsetDelete: 15
// COORDINATOR_NOT_AVAILABLE).

// ---------- IncrementalAlterConfigs / AlterConfigs ----------

type alterConfig struct {
	Name  string  `json:"name"`
	Value *string `json:"value"`
	Op    int8    `json:"op"`
}

type alterResource struct {
	Type    int8          `json:"type"`
	Name    string        `json:"name"`
	Configs []alterConfig `json:"configs"`
}

type alterBody struct {
	Incremental  bool            `json:"incremental"`
	ValidateOnly bool            `json:"validateOnly"`
	Resources    []alterResource `json:"resources"`
}

type alterAnswer struct {
	Resources []struct {
		hostError
		Type int8   `json:"type"`
		Name string `json:"name"`
	} `json:"resources"`
}

type alterKey struct {
	typ  int8
	name string
}

// askAlter relays the body and returns each resource's answer.
func (h *hostCall) askAlter(body alterBody) (map[alterKey]hostError, error) {
	var ans alterAnswer
	ok, err := h.ask("alterConfigs", defaultTimeout, body, &ans)
	if err != nil {
		return nil, err
	}
	out := map[alterKey]hostError{}
	if ok {
		for _, r := range ans.Resources {
			out[alterKey{r.Type, r.Name}] = r.hostError
		}
	}
	return out, nil
}

func answerFor(answered map[alterKey]hostError, typ int8, name string) hostError {
	if a, ok := answered[alterKey{typ, name}]; ok {
		return a
	}
	return hostError{Error: errRequestTimedOut}
}

func (r *Relay) incrementalAlterConfigs(h *hostCall, body []byte) ([]byte, bool, error) {
	req := kmsg.NewPtrIncrementalAlterConfigsRequest()
	if err := h.read(req, body); err != nil {
		return nil, false, err
	}
	out := alterBody{Incremental: true, ValidateOnly: req.ValidateOnly, Resources: []alterResource{}}
	for _, res := range req.Resources {
		ar := alterResource{Type: int8(res.ResourceType), Name: res.ResourceName, Configs: []alterConfig{}}
		for _, c := range res.Configs {
			ar.Configs = append(ar.Configs, alterConfig{Name: c.Name, Value: c.Value, Op: int8(c.Op)})
		}
		out.Resources = append(out.Resources, ar)
	}
	answered, err := h.askAlter(out)
	if err != nil {
		return nil, false, err
	}
	resp := newResponse(h, kmsg.NewPtrIncrementalAlterConfigsResponse())
	for _, res := range req.Resources {
		rr := kmsg.NewIncrementalAlterConfigsResponseResource()
		rr.ResourceType, rr.ResourceName = res.ResourceType, res.ResourceName
		a := answerFor(answered, int8(res.ResourceType), res.ResourceName)
		rr.ErrorCode, rr.ErrorMessage = a.Error, a.Message
		resp.Resources = append(resp.Resources, rr)
	}
	return reply(resp)
}

func (r *Relay) alterConfigs(h *hostCall, body []byte) ([]byte, bool, error) {
	req := kmsg.NewPtrAlterConfigsRequest()
	if err := h.read(req, body); err != nil {
		return nil, false, err
	}
	out := alterBody{Incremental: false, ValidateOnly: req.ValidateOnly, Resources: []alterResource{}}
	for _, res := range req.Resources {
		ar := alterResource{Type: int8(res.ResourceType), Name: res.ResourceName, Configs: []alterConfig{}}
		for _, c := range res.Configs {
			ar.Configs = append(ar.Configs, alterConfig{Name: c.Name, Value: c.Value, Op: 0})
		}
		out.Resources = append(out.Resources, ar)
	}
	answered, err := h.askAlter(out)
	if err != nil {
		return nil, false, err
	}
	resp := newResponse(h, kmsg.NewPtrAlterConfigsResponse())
	for _, res := range req.Resources {
		rr := kmsg.NewAlterConfigsResponseResource()
		rr.ResourceType, rr.ResourceName = res.ResourceType, res.ResourceName
		a := answerFor(answered, int8(res.ResourceType), res.ResourceName)
		rr.ErrorCode, rr.ErrorMessage = a.Error, a.Message
		resp.Resources = append(resp.Resources, rr)
	}
	return reply(resp)
}

// ---------- CreatePartitions ----------

type createPartitionsTopic struct {
	Name        string    `json:"name"`
	Count       int32     `json:"count"`
	Assignments [][]int32 `json:"assignments"`
}

type namedAnswer struct {
	hostError
	Name string `json:"name"`
}

func (r *Relay) createPartitions(h *hostCall, body []byte) ([]byte, bool, error) {
	req := kmsg.NewPtrCreatePartitionsRequest()
	if err := h.read(req, body); err != nil {
		return nil, false, err
	}
	out := struct {
		TimeoutMs    int32                   `json:"timeoutMs"`
		ValidateOnly bool                    `json:"validateOnly"`
		Topics       []createPartitionsTopic `json:"topics"`
	}{TimeoutMs: req.TimeoutMillis, ValidateOnly: req.ValidateOnly, Topics: []createPartitionsTopic{}}
	for _, t := range req.Topics {
		ct := createPartitionsTopic{Name: t.Topic, Count: t.Count}
		if t.Assignment != nil {
			ct.Assignments = [][]int32{}
			for _, a := range t.Assignment {
				ct.Assignments = append(ct.Assignments, nonNilInt32(a.Replicas))
			}
		}
		out.Topics = append(out.Topics, ct)
	}
	var ans struct {
		Topics []namedAnswer `json:"topics"`
	}
	ok, err := h.ask("createPartitions", defaultTimeout, out, &ans)
	if err != nil {
		return nil, false, err
	}
	answered := map[string]hostError{}
	if ok {
		for _, t := range ans.Topics {
			answered[t.Name] = t.hostError
		}
	}
	resp := newResponse(h, kmsg.NewPtrCreatePartitionsResponse())
	for _, t := range req.Topics {
		rt := kmsg.NewCreatePartitionsResponseTopic()
		rt.Topic = t.Topic
		a, found := answered[t.Topic]
		if !found {
			a = hostError{Error: errRequestTimedOut}
		}
		rt.ErrorCode, rt.ErrorMessage = a.Error, a.Message
		resp.Topics = append(resp.Topics, rt)
	}
	return reply(resp)
}

// ---------- DeleteTopics ----------

func (r *Relay) deleteTopics(h *hostCall, body []byte) ([]byte, bool, error) {
	req := kmsg.NewPtrDeleteTopicsRequest()
	if err := h.read(req, body); err != nil {
		return nil, false, err
	}
	// v6+ names topics by name or id; older versions by name only.
	type target struct {
		name string
		id   [16]byte
		byID bool
	}
	var targets []target
	if h.version >= 6 {
		for _, t := range req.Topics {
			if t.Topic != nil && *t.Topic != "" {
				targets = append(targets, target{name: *t.Topic})
			} else {
				targets = append(targets, target{id: t.TopicID, byID: true})
			}
		}
	} else {
		for _, n := range req.TopicNames {
			targets = append(targets, target{name: n})
		}
	}
	names := []namedTopicOnly{}
	for i, t := range targets {
		if t.byID {
			if n, ok := r.nameOf(t.id); ok {
				targets[i].name = n
			} else {
				continue
			}
		}
		names = append(names, namedTopicOnly{targets[i].name})
	}
	answered := map[string]hostError{}
	if len(names) > 0 {
		var ans struct {
			Topics []namedAnswer `json:"topics"`
		}
		ok, err := h.ask("deleteTopics", defaultTimeout, struct {
			TimeoutMs int32            `json:"timeoutMs"`
			Topics    []namedTopicOnly `json:"topics"`
		}{req.TimeoutMillis, names}, &ans)
		if err != nil {
			return nil, false, err
		}
		if ok {
			for _, t := range ans.Topics {
				answered[t.Name] = t.hostError
			}
		}
	}
	resp := newResponse(h, kmsg.NewPtrDeleteTopicsResponse())
	for _, t := range targets {
		rt := kmsg.NewDeleteTopicsResponseTopic()
		if t.name == "" {
			rt.TopicID, rt.ErrorCode = t.id, errUnknownTopicID
			resp.Topics = append(resp.Topics, rt)
			continue
		}
		name := t.name
		rt.Topic = &name
		if id, ok := r.idOf(name); ok {
			rt.TopicID = id
		}
		a, found := answered[name]
		if !found {
			a = hostError{Error: errRequestTimedOut}
		}
		rt.ErrorCode, rt.ErrorMessage = a.Error, a.Message
		resp.Topics = append(resp.Topics, rt)
	}
	return reply(resp)
}

type namedTopicOnly struct {
	Name string `json:"name"`
}

// ---------- DeleteGroups ----------

func (r *Relay) deleteGroups(h *hostCall, body []byte) ([]byte, bool, error) {
	req := kmsg.NewPtrDeleteGroupsRequest()
	if err := h.read(req, body); err != nil {
		return nil, false, err
	}
	var ans struct {
		Groups []struct {
			hostError
			GroupID string `json:"groupId"`
		} `json:"groups"`
	}
	ok, err := h.ask("deleteGroups", defaultTimeout, describeGroupsBody{nonNilStrings(req.Groups)}, &ans)
	if err != nil {
		return nil, false, err
	}
	answered := map[string]hostError{}
	if ok {
		for _, g := range ans.Groups {
			answered[g.GroupID] = g.hostError
		}
	}
	resp := newResponse(h, kmsg.NewPtrDeleteGroupsResponse())
	for _, id := range req.Groups {
		rg := kmsg.NewDeleteGroupsResponseGroup()
		rg.Group = id
		a, found := answered[id]
		if !found {
			a = hostError{Error: errCoordinatorNotAvailable}
		}
		rg.ErrorCode, rg.ErrorMessage = a.Error, a.Message
		resp.Groups = append(resp.Groups, rg)
	}
	return reply(resp)
}

// ---------- OffsetDelete ----------

type offsetDeleteBody struct {
	Group  string              `json:"group"`
	Topics []namedTopic[int32] `json:"topics"`
}

// offsetDelete relays OffsetDelete (v0) as offsetDelete. A group-level error
// (69 GROUP_ID_NOT_FOUND, 16 NOT_COORDINATOR, 15) is the response's only
// content, as Kafka's error response; otherwise each partition carries its
// own code (86 GROUP_SUBSCRIBED_TO_TOPIC, 3), 15 where the host left it out.
func (r *Relay) offsetDelete(h *hostCall, body []byte) ([]byte, bool, error) {
	req := kmsg.NewPtrOffsetDeleteRequest()
	if err := h.read(req, body); err != nil {
		return nil, false, err
	}
	out := offsetDeleteBody{Group: req.Group, Topics: []namedTopic[int32]{}}
	for _, t := range req.Topics {
		nt := namedTopic[int32]{Name: t.Topic, Partitions: []int32{}}
		for _, p := range t.Partitions {
			nt.Partitions = append(nt.Partitions, p.Partition)
		}
		out.Topics = append(out.Topics, nt)
	}
	var ans struct {
		hostError
		Topics []namedTopic[partitionError] `json:"topics"`
	}
	ok, err := h.ask("offsetDelete", defaultTimeout, out, &ans)
	if err != nil {
		return nil, false, err
	}
	resp := newResponse(h, kmsg.NewPtrOffsetDeleteResponse())
	if !ok {
		resp.ErrorCode = errCoordinatorNotAvailable
		return reply(resp)
	}
	if ans.Error != 0 {
		logDropped(ans.hostError, "offsetDelete", "%s", req.Group)
		resp.ErrorCode = ans.Error
		return reply(resp)
	}
	answered := map[tp]partitionError{}
	for _, at := range ans.Topics {
		for _, ap := range at.Partitions {
			answered[tp{at.Name, ap.Partition}] = ap
		}
	}
	for _, t := range req.Topics {
		rt := kmsg.NewOffsetDeleteResponseTopic()
		rt.Topic = t.Topic
		for _, p := range t.Partitions {
			rp := kmsg.NewOffsetDeleteResponseTopicPartition()
			rp.Partition = p.Partition
			if a, found := answered[tp{t.Topic, p.Partition}]; found {
				rp.ErrorCode = a.Error
				logDropped(a.hostError, "offsetDelete", "%s %s/%d", req.Group, t.Topic, p.Partition)
			} else {
				rp.ErrorCode = errCoordinatorNotAvailable
			}
			rt.Partitions = append(rt.Partitions, rp)
		}
		resp.Topics = append(resp.Topics, rt)
	}
	return reply(resp)
}

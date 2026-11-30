package relay

import (
	"github.com/twmb/franz-go/pkg/kmsg"
)

// DeleteRecords (docs/protocol-v4.md `deleteRecords`): an admin tool's purge
// (Kafbat's "Clear messages", kafka-delete-records.sh). The host moves each
// partition's log start offset and answers the new low watermark. A partition
// the host left out, or every partition on a host timeout or no host, gets
// 7 REQUEST_TIMED_OUT with low watermark -1, as a broker whose delete did not
// complete in time answers.

type deleteRecordsPartition struct {
	Partition int32 `json:"partition"`
	Offset    int64 `json:"offset"`
}

type deleteRecordsTopic struct {
	Name       string                   `json:"name"`
	Partitions []deleteRecordsPartition `json:"partitions"`
}

type deleteRecordsAnswer struct {
	Topics []struct {
		Name       string `json:"name"`
		Partitions []struct {
			hostError
			Partition    int32 `json:"partition"`
			LowWatermark int64 `json:"lowWatermark"`
		} `json:"partitions"`
	} `json:"topics"`
}

func (r *Relay) deleteRecords(h *hostCall, body []byte) ([]byte, bool, error) {
	req := kmsg.NewPtrDeleteRecordsRequest()
	if err := h.read(req, body); err != nil {
		return nil, false, err
	}
	topics := make([]deleteRecordsTopic, 0, len(req.Topics))
	for _, t := range req.Topics {
		parts := make([]deleteRecordsPartition, 0, len(t.Partitions))
		for _, p := range t.Partitions {
			parts = append(parts, deleteRecordsPartition{Partition: p.Partition, Offset: p.Offset})
		}
		topics = append(topics, deleteRecordsTopic{Name: t.Topic, Partitions: parts})
	}
	type key struct {
		topic     string
		partition int32
	}
	type result struct {
		hostError
		lowWatermark int64
	}
	answered := map[key]result{}
	if len(topics) > 0 {
		var ans deleteRecordsAnswer
		ok, err := h.ask("deleteRecords", defaultTimeout, struct {
			TimeoutMs int32                `json:"timeoutMs"`
			Topics    []deleteRecordsTopic `json:"topics"`
		}{req.TimeoutMillis, topics}, &ans)
		if err != nil {
			return nil, false, err
		}
		if ok {
			for _, t := range ans.Topics {
				for _, p := range t.Partitions {
					answered[key{t.Name, p.Partition}] = result{p.hostError, p.LowWatermark}
				}
			}
		}
	}
	resp := newResponse(h, kmsg.NewPtrDeleteRecordsResponse())
	for _, t := range req.Topics {
		rt := kmsg.NewDeleteRecordsResponseTopic()
		rt.Topic = t.Topic
		for _, p := range t.Partitions {
			rp := kmsg.NewDeleteRecordsResponseTopicPartition()
			rp.Partition = p.Partition
			a, found := answered[key{t.Topic, p.Partition}]
			if !found {
				a = result{hostError{Error: errRequestTimedOut}, -1}
			}
			// DeleteRecords has no error message field at any version.
			logDropped(a.hostError, "deleteRecords", "%s-%d", t.Topic, p.Partition)
			rp.ErrorCode, rp.LowWatermark = a.Error, a.lowWatermark
			rt.Partitions = append(rt.Partitions, rp)
		}
		resp.Topics = append(resp.Topics, rt)
	}
	return reply(resp)
}

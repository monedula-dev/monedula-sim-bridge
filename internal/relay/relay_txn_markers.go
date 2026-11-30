package relay

import (
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Hanging transaction APIs (docs/protocol-v4.md, protocol v4): DescribeProducers
// and WriteTxnMarkers, which kafka-transactions.sh find-hanging and abort (and
// Admin.describeProducers / Admin.abortTransaction) use. DescribeProducers
// answers each partition's active producers from a replica of it;
// WriteTxnMarkers, sent by an admin client to a partition's leader, writes a
// marker for one producer behind the transaction coordinator (abort ends a
// hanging transaction). A partition the host left out, or every partition on
// a host timeout or no host, gets 7 REQUEST_TIMED_OUT, as a broker whose
// read or marker write did not complete in time answers.

// ---------- DescribeProducers ----------

type describeProducersAnswer struct {
	Topics []struct {
		Name       string `json:"name"`
		Partitions []struct {
			hostError
			Partition       int32 `json:"partition"`
			ActiveProducers []struct {
				ProducerID            int64 `json:"producerId"`
				ProducerEpoch         int32 `json:"producerEpoch"`
				LastSequence          int32 `json:"lastSequence"`
				LastTimestamp         int64 `json:"lastTimestamp"`
				CoordinatorEpoch      int32 `json:"coordinatorEpoch"`
				CurrentTxnStartOffset int64 `json:"currentTxnStartOffset"`
			} `json:"activeProducers"`
		} `json:"partitions"`
	} `json:"topics"`
}

type tpKey struct {
	topic     string
	partition int32
}

func (r *Relay) describeProducers(h *hostCall, body []byte) ([]byte, bool, error) {
	req := kmsg.NewPtrDescribeProducersRequest()
	if err := h.read(req, body); err != nil {
		return nil, false, err
	}
	topics := make([]namedTopic[int32], 0, len(req.Topics))
	for _, t := range req.Topics {
		topics = append(topics, namedTopic[int32]{Name: t.Topic, Partitions: nonNil(t.Partitions)})
	}
	answered := map[tpKey]kmsg.DescribeProducersResponseTopicPartition{}
	if len(topics) > 0 {
		var ans describeProducersAnswer
		ok, err := h.ask("describeProducers", defaultTimeout, struct {
			Topics []namedTopic[int32] `json:"topics"`
		}{topics}, &ans)
		if err != nil {
			return nil, false, err
		}
		if ok {
			for _, t := range ans.Topics {
				for _, p := range t.Partitions {
					rp := kmsg.NewDescribeProducersResponseTopicPartition()
					rp.Partition, rp.ErrorCode, rp.ErrorMessage = p.Partition, p.Error, p.Message
					for _, a := range p.ActiveProducers {
						s := kmsg.NewDescribeProducersResponseTopicPartitionActiveProducer()
						s.ProducerID, s.ProducerEpoch, s.LastSequence = a.ProducerID, a.ProducerEpoch, a.LastSequence
						s.LastTimestamp, s.CoordinatorEpoch, s.CurrentTxnStartOffset = a.LastTimestamp, a.CoordinatorEpoch, a.CurrentTxnStartOffset
						rp.ActiveProducers = append(rp.ActiveProducers, s)
					}
					answered[tpKey{t.Name, p.Partition}] = rp
				}
			}
		}
	}
	resp := newResponse(h, kmsg.NewPtrDescribeProducersResponse())
	for _, t := range req.Topics {
		rt := kmsg.NewDescribeProducersResponseTopic()
		rt.Topic = t.Topic
		for _, p := range t.Partitions {
			rp, found := answered[tpKey{t.Topic, p}]
			if !found {
				rp = kmsg.NewDescribeProducersResponseTopicPartition()
				rp.Partition, rp.ErrorCode = p, errRequestTimedOut
			}
			rt.Partitions = append(rt.Partitions, rp)
		}
		resp.Topics = append(resp.Topics, rt)
	}
	return reply(resp)
}

// ---------- WriteTxnMarkers ----------

type txnMarker struct {
	ProducerID       int64 `json:"producerId"`
	ProducerEpoch    int16 `json:"producerEpoch"`
	Committed        bool  `json:"committed"`
	CoordinatorEpoch int32 `json:"coordinatorEpoch"`
	// 0 before v2, which has no such field (KIP-1228).
	TransactionVersion int8                `json:"transactionVersion"`
	Topics             []namedTopic[int32] `json:"topics"`
}

type writeTxnMarkersAnswer struct {
	Markers []struct {
		ProducerID int64 `json:"producerId"`
		Topics     []struct {
			Name       string `json:"name"`
			Partitions []struct {
				hostError
				Partition int32 `json:"partition"`
			} `json:"partitions"`
		} `json:"topics"`
	} `json:"markers"`
}

func (r *Relay) writeTxnMarkers(h *hostCall, body []byte) ([]byte, bool, error) {
	req := kmsg.NewPtrWriteTxnMarkersRequest()
	if err := h.read(req, body); err != nil {
		return nil, false, err
	}
	markers := make([]txnMarker, 0, len(req.Markers))
	for _, m := range req.Markers {
		tm := txnMarker{
			ProducerID: m.ProducerID, ProducerEpoch: m.ProducerEpoch, Committed: m.Committed,
			CoordinatorEpoch: m.CoordinatorEpoch, Topics: []namedTopic[int32]{},
		}
		if h.version >= 2 {
			tm.TransactionVersion = m.TransactionVersion
		}
		for _, t := range m.Topics {
			tm.Topics = append(tm.Topics, namedTopic[int32]{Name: t.Topic, Partitions: nonNil(t.Partitions)})
		}
		markers = append(markers, tm)
	}
	// The host answers the markers in the request's order.
	answered := map[int]map[tpKey]hostError{}
	if len(markers) > 0 {
		var ans writeTxnMarkersAnswer
		ok, err := h.ask("writeTxnMarkers", defaultTimeout, struct {
			Markers []txnMarker `json:"markers"`
		}{markers}, &ans)
		if err != nil {
			return nil, false, err
		}
		if ok {
			for i, m := range ans.Markers {
				if i >= len(req.Markers) || m.ProducerID != req.Markers[i].ProducerID {
					break
				}
				answered[i] = map[tpKey]hostError{}
				for _, t := range m.Topics {
					for _, p := range t.Partitions {
						answered[i][tpKey{t.Name, p.Partition}] = p.hostError
					}
				}
			}
		}
	}
	resp := newResponse(h, kmsg.NewPtrWriteTxnMarkersResponse())
	for i, m := range req.Markers {
		rm := kmsg.NewWriteTxnMarkersResponseMarker()
		rm.ProducerID = m.ProducerID
		for _, t := range m.Topics {
			rt := kmsg.NewWriteTxnMarkersResponseMarkerTopic()
			rt.Topic = t.Topic
			for _, p := range t.Partitions {
				rp := kmsg.NewWriteTxnMarkersResponseMarkerTopicPartition()
				rp.Partition = p
				e, found := answered[i][tpKey{t.Topic, p}]
				if !found {
					e = hostError{Error: errRequestTimedOut}
				}
				// WriteTxnMarkers has no error message field at any version.
				logDropped(e, "writeTxnMarkers", "producer %d %s-%d", m.ProducerID, t.Topic, p)
				rp.ErrorCode = e.Error
				rt.Partitions = append(rt.Partitions, rp)
			}
			rm.Topics = append(rm.Topics, rt)
		}
		resp.Markers = append(resp.Markers, rm)
	}
	return reply(resp)
}

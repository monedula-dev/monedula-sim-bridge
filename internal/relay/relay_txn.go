package relay

import (
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Transaction APIs (docs/protocol-v4.md, protocol v4): AddPartitionsToTxn,
// AddOffsetsToTxn and EndTxn go to the transaction coordinator, which the
// host runs beside the group coordinator; TxnOffsetCommit goes to the group's
// coordinator. None of these responses has an error message field, so a host
// message is logged. On a host timeout or no host every error code is 15
// COORDINATOR_NOT_AVAILABLE, which clients retry after looking up the
// coordinator again, as for the group APIs.

// txnIDBody is what every transaction API carries about the producer.
type txnIDBody struct {
	TransactionalID string `json:"transactionalId"`
	ProducerID      int64  `json:"producerId"`
	ProducerEpoch   int16  `json:"producerEpoch"`
}

// ---------- AddPartitionsToTxn ----------

type addPartitionsBody struct {
	txnIDBody
	Topics []namedTopic[int32] `json:"topics"`
}

func (r *Relay) addPartitionsToTxn(h *hostCall, body []byte) ([]byte, bool, error) {
	req := kmsg.NewPtrAddPartitionsToTxnRequest()
	if err := h.read(req, body); err != nil {
		return nil, false, err
	}
	out := addPartitionsBody{
		txnIDBody: txnIDBody{TransactionalID: req.TransactionalID, ProducerID: req.ProducerID, ProducerEpoch: req.ProducerEpoch},
		Topics:    []namedTopic[int32]{},
	}
	for _, t := range req.Topics {
		out.Topics = append(out.Topics, namedTopic[int32]{Name: t.Topic, Partitions: nonNil(t.Partitions)})
	}
	var ans struct {
		Topics []namedTopic[partitionError] `json:"topics"`
	}
	ok, err := h.ask("addPartitionsToTxn", defaultTimeout, out, &ans)
	if err != nil {
		return nil, false, err
	}
	answered := map[tp]int16{}
	if ok {
		for _, at := range ans.Topics {
			for _, ap := range at.Partitions {
				answered[tp{at.Name, ap.Partition}] = ap.Error
				logDropped(ap.hostError, "addPartitionsToTxn", "%s %s/%d", req.TransactionalID, at.Name, ap.Partition)
			}
		}
	}
	resp := newResponse(h, kmsg.NewPtrAddPartitionsToTxnResponse())
	for _, t := range req.Topics {
		rt := kmsg.NewAddPartitionsToTxnResponseTopic()
		rt.Topic = t.Topic
		for _, p := range t.Partitions {
			rp := kmsg.NewAddPartitionsToTxnResponseTopicPartition()
			rp.Partition = p
			if code, found := answered[tp{t.Topic, p}]; found {
				rp.ErrorCode = code
			} else {
				rp.ErrorCode = errCoordinatorNotAvailable // timeout, no host, or the host left it out
			}
			rt.Partitions = append(rt.Partitions, rp)
		}
		resp.Topics = append(resp.Topics, rt)
	}
	return reply(resp)
}

// ---------- AddOffsetsToTxn ----------

type addOffsetsBody struct {
	txnIDBody
	GroupID string `json:"groupId"`
}

func (r *Relay) addOffsetsToTxn(h *hostCall, body []byte) ([]byte, bool, error) {
	req := kmsg.NewPtrAddOffsetsToTxnRequest()
	if err := h.read(req, body); err != nil {
		return nil, false, err
	}
	out := addOffsetsBody{
		txnIDBody: txnIDBody{TransactionalID: req.TransactionalID, ProducerID: req.ProducerID, ProducerEpoch: req.ProducerEpoch},
		GroupID:   req.Group,
	}
	code, err := r.askError(h, "addOffsetsToTxn", req.TransactionalID, out)
	if err != nil {
		return nil, false, err
	}
	resp := newResponse(h, kmsg.NewPtrAddOffsetsToTxnResponse())
	resp.ErrorCode = code
	return reply(resp)
}

// askError relays a request whose answer is one error code, and gives the
// fallback 15 when the host does not answer. err is set only when the client
// went away.
func (r *Relay) askError(h *hostCall, api, txnID string, body any) (int16, error) {
	var ans hostError
	ok, err := h.ask(api, defaultTimeout, body, &ans)
	if err != nil {
		return 0, err
	}
	if !ok {
		return errCoordinatorNotAvailable, nil
	}
	logDropped(ans, api, "%s", txnID)
	return ans.Error, nil
}

// ---------- EndTxn ----------

type endTxnBody struct {
	txnIDBody
	Committed bool `json:"committed"`
}

func (r *Relay) endTxn(h *hostCall, body []byte) ([]byte, bool, error) {
	req := kmsg.NewPtrEndTxnRequest()
	if err := h.read(req, body); err != nil {
		return nil, false, err
	}
	out := endTxnBody{
		txnIDBody: txnIDBody{TransactionalID: req.TransactionalID, ProducerID: req.ProducerID, ProducerEpoch: req.ProducerEpoch},
		Committed: req.Commit,
	}
	// v5 (transaction version 2): the answer carries the producer id and
	// epoch the end bumped to; before v5 the fields are not sent.
	var ans struct {
		hostError
		ProducerID    *int64 `json:"producerId"`
		ProducerEpoch *int16 `json:"producerEpoch"`
	}
	ok, err := h.ask("endTxn", defaultTimeout, out, &ans)
	if err != nil {
		return nil, false, err
	}
	resp := newResponse(h, kmsg.NewPtrEndTxnResponse())
	resp.ProducerID, resp.ProducerEpoch = -1, -1
	if !ok {
		resp.ErrorCode = errCoordinatorNotAvailable
		return reply(resp)
	}
	logDropped(ans.hostError, "endTxn", "%s", req.TransactionalID)
	resp.ErrorCode = ans.Error
	if ans.Error == 0 && ans.ProducerID != nil && ans.ProducerEpoch != nil {
		resp.ProducerID, resp.ProducerEpoch = *ans.ProducerID, *ans.ProducerEpoch
	}
	return reply(resp)
}

// ---------- TxnOffsetCommit ----------

type txnCommitBody struct {
	txnIDBody
	GroupID         string                            `json:"groupId"`
	GenerationID    int32                             `json:"generationId"`
	MemberID        string                            `json:"memberId"`
	GroupInstanceID *string                           `json:"groupInstanceId"`
	Topics          []namedTopic[commitPartitionBody] `json:"topics"`
}

func (r *Relay) txnOffsetCommit(h *hostCall, body []byte) ([]byte, bool, error) {
	req := kmsg.NewPtrTxnOffsetCommitRequest()
	if err := h.read(req, body); err != nil {
		return nil, false, err
	}
	out := txnCommitBody{
		txnIDBody:    txnIDBody{TransactionalID: req.TransactionalID, ProducerID: req.ProducerID, ProducerEpoch: req.ProducerEpoch},
		GroupID:      req.Group,
		GenerationID: -1,
		Topics:       []namedTopic[commitPartitionBody]{},
	}
	if h.version >= 3 { // v0-v2 carry no member: -1 and "" as Kafka reads them
		out.GenerationID, out.MemberID, out.GroupInstanceID = req.Generation, req.MemberID, req.InstanceID
	}
	for _, t := range req.Topics {
		nt := namedTopic[commitPartitionBody]{Name: t.Topic, Partitions: []commitPartitionBody{}}
		for _, p := range t.Partitions {
			nt.Partitions = append(nt.Partitions, commitPartitionBody{Partition: p.Partition, Offset: p.Offset, Metadata: p.Metadata})
		}
		out.Topics = append(out.Topics, nt)
	}
	var ans struct {
		Topics []namedTopic[partitionError] `json:"topics"`
	}
	ok, err := h.ask("txnOffsetCommit", defaultTimeout, out, &ans)
	if err != nil {
		return nil, false, err
	}
	answered := map[tp]int16{}
	if ok {
		for _, at := range ans.Topics {
			for _, ap := range at.Partitions {
				answered[tp{at.Name, ap.Partition}] = ap.Error
				logDropped(ap.hostError, "txnOffsetCommit", "%s %s/%d", req.Group, at.Name, ap.Partition)
			}
		}
	}
	resp := newResponse(h, kmsg.NewPtrTxnOffsetCommitResponse())
	for _, t := range req.Topics {
		rt := kmsg.NewTxnOffsetCommitResponseTopic()
		rt.Topic = t.Topic
		for _, p := range t.Partitions {
			rp := kmsg.NewTxnOffsetCommitResponseTopicPartition()
			rp.Partition = p.Partition
			if code, found := answered[tp{t.Topic, p.Partition}]; found {
				rp.ErrorCode = code
			} else {
				rp.ErrorCode = errCoordinatorNotAvailable // timeout, no host, or the host left it out
			}
			rt.Partitions = append(rt.Partitions, rp)
		}
		resp.Topics = append(resp.Topics, rt)
	}
	return reply(resp)
}

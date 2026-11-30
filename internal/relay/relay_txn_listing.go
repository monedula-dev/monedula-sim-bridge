package relay

import (
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Transaction listing APIs (docs/protocol-v4.md, protocol v4):
// DescribeTransactions and ListTransactions, which kafka-transactions.sh
// (describe, list) and admin UIs use to show the transaction coordinator's
// state. As for the group listing APIs, each broker answers for the
// transactional ids it coordinates; the host knows where they are. On a host
// timeout or no host the error code is 15 COORDINATOR_NOT_AVAILABLE, which
// admin clients retry.

// ---------- DescribeTransactions ----------

type describeTxnsBody struct {
	TransactionalIDs []string `json:"transactionalIds"`
}

type describedTxn struct {
	hostError
	TransactionalID        string              `json:"transactionalId"`
	TransactionState       string              `json:"transactionState"`
	TransactionTimeoutMs   int32               `json:"transactionTimeoutMs"`
	TransactionStartTimeMs int64               `json:"transactionStartTimeMs"`
	ProducerID             int64               `json:"producerId"`
	ProducerEpoch          int16               `json:"producerEpoch"`
	Topics                 []namedTopic[int32] `json:"topics"`
}

func (r *Relay) describeTransactions(h *hostCall, body []byte) ([]byte, bool, error) {
	req := kmsg.NewPtrDescribeTransactionsRequest()
	if err := h.read(req, body); err != nil {
		return nil, false, err
	}
	var ans struct {
		TransactionStates []describedTxn `json:"transactionStates"`
	}
	ok, err := h.ask("describeTransactions", defaultTimeout, describeTxnsBody{nonNilStrings(req.TransactionalIDs)}, &ans)
	if err != nil {
		return nil, false, err
	}
	answered := map[string]describedTxn{}
	if ok {
		for _, s := range ans.TransactionStates {
			answered[s.TransactionalID] = s
		}
	}
	resp := newResponse(h, kmsg.NewPtrDescribeTransactionsResponse())
	for _, id := range req.TransactionalIDs {
		rs := kmsg.NewDescribeTransactionsResponseTransactionState()
		rs.TransactionalID = id
		s, found := answered[id]
		if !found {
			// Timeout, no host, or the host left it out.
			rs.ErrorCode = errCoordinatorNotAvailable
			resp.TransactionStates = append(resp.TransactionStates, rs)
			continue
		}
		logDropped(s.hostError, "describeTransactions", "%s", id) // no error message field
		rs.ErrorCode = s.Error
		rs.State, rs.TimeoutMillis, rs.StartTimestamp = s.TransactionState, s.TransactionTimeoutMs, s.TransactionStartTimeMs
		rs.ProducerID, rs.ProducerEpoch = s.ProducerID, s.ProducerEpoch
		for _, t := range s.Topics {
			rt := kmsg.NewDescribeTransactionsResponseTransactionStateTopic()
			rt.Topic, rt.Partitions = t.Name, nonNil(t.Partitions)
			rs.Topics = append(rs.Topics, rt)
		}
		resp.TransactionStates = append(resp.TransactionStates, rs)
	}
	return reply(resp)
}

// ---------- ListTransactions ----------

type listTxnsBody struct {
	StateFilters      []string `json:"stateFilters"`
	ProducerIDFilters []int64  `json:"producerIdFilters"`
	// -1 (no filter) before v1, which has no such field.
	DurationFilterMs int64 `json:"durationFilterMs"`
	// null before v2, which has no such field.
	TransactionalIDPattern *string `json:"transactionalIdPattern"`
}

type listTxnsAnswer struct {
	hostError
	UnknownStateFilters []string `json:"unknownStateFilters"`
	TransactionStates   []struct {
		TransactionalID  string `json:"transactionalId"`
		ProducerID       int64  `json:"producerId"`
		TransactionState string `json:"transactionState"`
	} `json:"transactionStates"`
}

func (r *Relay) listTransactions(h *hostCall, body []byte) ([]byte, bool, error) {
	req := kmsg.NewPtrListTransactionsRequest()
	if err := h.read(req, body); err != nil {
		return nil, false, err
	}
	out := listTxnsBody{
		StateFilters:      nonNilStrings(req.StateFilters),
		ProducerIDFilters: req.ProducerIDFilters,
		DurationFilterMs:  -1,
	}
	if out.ProducerIDFilters == nil {
		out.ProducerIDFilters = []int64{}
	}
	if h.version >= 1 {
		out.DurationFilterMs = req.DurationFilterMillis
	}
	if h.version >= 2 {
		out.TransactionalIDPattern = req.TransactionalIDPattern
	}
	var ans listTxnsAnswer
	ok, err := h.ask("listTransactions", defaultTimeout, out, &ans)
	if err != nil {
		return nil, false, err
	}
	if !ok {
		ans = listTxnsAnswer{hostError: hostError{Error: errCoordinatorNotAvailable}}
	}
	logDropped(ans.hostError, "listTransactions", "node %d", h.conn.NodeID)
	resp := newResponse(h, kmsg.NewPtrListTransactionsResponse())
	resp.ErrorCode = ans.Error
	resp.UnknownStateFilters = nonNilStrings(ans.UnknownStateFilters)
	for _, s := range ans.TransactionStates {
		rs := kmsg.NewListTransactionsResponseTransactionState()
		rs.TransactionalID, rs.ProducerID, rs.TransactionState = s.TransactionalID, s.ProducerID, s.TransactionState
		resp.TransactionStates = append(resp.TransactionStates, rs)
	}
	return reply(resp)
}

package fakehost

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/twmb/franz-go/pkg/kmsg"
)

func newTestHost() *Host {
	return &Host{
		alive:     map[int]bool{1: true, 2: true, 3: true},
		topics:    map[string]*topic{},
		producers: map[int64]int16{},
		nextPID:   4001,
		seqs:      map[seqKey]*seqState{},
		groups:    map[string]*group{},
		txns:      map[string]*txn{},
	}
}

func initPID(t *testing.T, h *Host, body string) map[string]any {
	t.Helper()
	out, err := h.initProducerID(json.RawMessage(body))
	if err != nil {
		t.Fatal(err)
	}
	b, _ := json.Marshal(out)
	var m map[string]any
	json.Unmarshal(b, &m)
	return m
}

// The contract's producer-id and sequence rules: ids from 4001, epoch bump
// for the current epoch, 47 for unknown ids or epochs, a transactional id its
// own producer id with an epoch bump per init,
// duplicates of the last 5 batches answered with their original offset, 45
// for a gap.
func TestProducerIDsAndSequences(t *testing.T) {
	h := newTestHost()
	if m := initPID(t, h, `{"transactionalId":null,"producerId":-1,"producerEpoch":-1}`); m["producerId"] != 4001.0 || m["producerEpoch"] != 0.0 {
		t.Fatalf("first id %v", m)
	}
	if m := initPID(t, h, `{"transactionalId":"tx","producerId":-1,"producerEpoch":-1}`); m["error"] != 0.0 || m["producerId"] != 4002.0 || m["producerEpoch"] != 0.0 {
		t.Fatalf("transactional %v", m)
	}
	if m := initPID(t, h, `{"transactionalId":"tx","producerId":-1,"producerEpoch":-1}`); m["producerId"] != 4002.0 || m["producerEpoch"] != 1.0 {
		t.Fatalf("transactional again %v", m)
	}
	if m := initPID(t, h, `{"transactionalId":null,"producerId":4001,"producerEpoch":0}`); m["producerEpoch"] != 1.0 {
		t.Fatalf("bump %v", m)
	}
	if m := initPID(t, h, `{"transactionalId":null,"producerId":4001,"producerEpoch":0}`); m["error"] != 47.0 {
		t.Fatalf("old epoch bump %v", m)
	}

	k := seqKey{4001, "orders", 0}
	if code, _ := h.checkSequence(k, 0, 0, 1); code != errInvalidEpoch {
		t.Fatalf("old epoch: %d", code)
	}
	if code, _ := h.checkSequence(seqKey{9, "orders", 0}, 0, 0, 1); code != errInvalidEpoch {
		t.Fatalf("unknown id: %d", code)
	}
	if code, _ := h.checkSequence(k, 1, 3, 1); code != errOutOfOrderSeq {
		t.Fatalf("first batch not at 0: %d", code)
	}
	h.rememberSequence(k, 1, seqBatch{0, 2, 10})
	h.rememberSequence(k, 1, seqBatch{2, 3, 12})
	if code, dup := h.checkSequence(k, 1, 0, 2); code != errNone || dup == nil || *dup != 10 {
		t.Fatalf("duplicate: %d %v", code, dup)
	}
	if code, dup := h.checkSequence(k, 1, 5, 1); code != errNone || dup != nil {
		t.Fatalf("next: %d %v", code, dup)
	}
	if code, _ := h.checkSequence(k, 1, 6, 1); code != errOutOfOrderSeq {
		t.Fatalf("gap: %d", code)
	}
}

// The coordinator follows fnv1a32(groupId) % alive over alive brokers sorted
// by nodeId, and moves when that broker dies.
func TestCoordinator(t *testing.T) {
	h := newTestHost()
	fnv1a32 := func(s string) uint32 { // FNV-1a, spelled out
		x := uint32(2166136261)
		for i := 0; i < len(s); i++ {
			x ^= uint32(s[i])
			x *= 16777619
		}
		return x
	}
	for _, g := range []string{"g1", "g2", "orders-app", ""} {
		if want := int(fnv1a32(g)%3) + 1; h.coordinator(g) != want {
			t.Fatalf("coordinator(%q) = %d, want %d", g, h.coordinator(g), want)
		}
	}
	got := h.coordinator("g1")
	h.alive[got] = false
	if moved := h.coordinator("g1"); moved == got || moved < 1 {
		t.Fatalf("coordinator stayed on dead %d (%d)", got, moved)
	}
	h.alive = map[int]bool{}
	if c := h.coordinator("g1"); c != -1 {
		t.Fatalf("no alive brokers: %d", c)
	}
}

func call(t *testing.T, f func(json.RawMessage) (any, error), body string) map[string]any {
	t.Helper()
	out, err := f(json.RawMessage(body))
	if err != nil {
		t.Fatal(err)
	}
	b, _ := json.Marshal(out)
	var m map[string]any
	json.Unmarshal(b, &m)
	return m
}

// Offsets sent to a transaction are pending until the commit: OffsetFetch
// with requireStable answers 88 for them, without it the old offset; the
// commit applies them, an abort drops them.
func TestTxnOffsetsPendingUntilCommit(t *testing.T) {
	h := newTestHost()
	h.changed = make(chan struct{})
	h.addTopic("orders", 1, 2, 3)
	initPID(t, h, `{"transactionalId":"tx","producerId":-1,"producerEpoch":-1}`)
	node := h.coordinator("g1")
	commitBody := `{"transactionalId":"tx","producerId":4001,"producerEpoch":0,"groupId":"g1","topics":[{"name":"orders","partitions":[{"partition":0,"offset":7,"metadata":null}]}]}`
	fetch := func(stable bool) []any {
		b := `{"requireStable":false,"groups":[{"groupId":"g1","topics":[{"name":"orders","partitions":[0]}]}]}`
		if stable {
			b = `{"requireStable":true,"groups":[{"groupId":"g1","topics":[{"name":"orders","partitions":[0]}]}]}`
		}
		m := call(t, h.offsetFetch, b)
		p := m["groups"].([]any)[0].(map[string]any)["topics"].([]any)[0].(map[string]any)["partitions"].([]any)[0].(map[string]any)
		return []any{p["offset"], p["error"]}
	}
	commit := func(body string) any {
		m := call(t, func(r json.RawMessage) (any, error) { return h.txnOffsetCommit(node, r) }, body)
		return m["topics"].([]any)[0].(map[string]any)["partitions"].([]any)[0].(map[string]any)["error"]
	}
	if e := commit(commitBody); e != 48.0 {
		t.Fatalf("txnOffsetCommit before addOffsetsToTxn: %v", e)
	}
	for round, committed := range []bool{false, true} {
		if m := call(t, h.addOffsetsToTxn, `{"transactionalId":"tx","producerId":4001,"producerEpoch":0,"groupId":"g1"}`); m["error"] != 0.0 {
			t.Fatalf("addOffsetsToTxn %v", m)
		}
		if e := commit(commitBody); e != 0.0 {
			t.Fatalf("txnOffsetCommit %v", e)
		}
		if got := fetch(true); got[0] != -1.0 || got[1] != 88.0 {
			t.Fatalf("round %d requireStable %v", round, got)
		}
		if got := fetch(false); got[1] != 0.0 || got[0] != -1.0 {
			t.Fatalf("round %d not stable %v", round, got)
		}
		end := `{"transactionalId":"tx","producerId":4001,"producerEpoch":0,"committed":false}`
		if committed {
			end = `{"transactionalId":"tx","producerId":4001,"producerEpoch":0,"committed":true}`
		}
		if m := call(t, h.endTxn, end); m["error"] != 0.0 {
			t.Fatalf("endTxn %v", m)
		}
	}
	if got := fetch(true); got[0] != 7.0 || got[1] != 0.0 {
		t.Fatalf("after the commit %v", got)
	}
	// The old epoch is fenced once the id is initialized again.
	initPID(t, h, `{"transactionalId":"tx","producerId":-1,"producerEpoch":-1}`)
	if m := call(t, h.endTxn, `{"transactionalId":"tx","producerId":4001,"producerEpoch":0,"committed":true}`); m["error"] != 90.0 {
		t.Fatalf("fenced endTxn %v", m)
	}
}

// Gateway mode: offsetDelete deletes an empty group's offsets, answers 86
// for a topic a member subscribes to, 3 for an unknown partition and 69 for
// an unknown group; FindCoordinator key type 1 answers 53 and InitProducerId
// with a transactional id 35, as the Iggy gateway.
func TestGatewayOffsetDeleteAndRefusals(t *testing.T) {
	h := newTestHost()
	h.gateway = true
	h.alive = map[int]bool{1: true}
	h.addTopic("orders", 1, 1, 1)
	g := h.groupFor("g")
	g.offsets["orders"] = map[int32]commit{0: {offset: 5}, 1: {offset: 7}}
	del := func(nodeID int) func(json.RawMessage) (any, error) {
		return func(raw json.RawMessage) (any, error) { return h.offsetDelete(nodeID, raw) }
	}
	m := call(t, del(1), `{"group":"g","topics":[{"name":"orders","partitions":[0,9]}]}`)
	b, _ := json.Marshal(m)
	if string(b) != `{"error":0,"topics":[{"name":"orders","partitions":[{"error":0,"partition":0},{"error":3,"partition":9}]}]}` {
		t.Fatalf("delete: %s", b)
	}
	if _, ok := g.offsets["orders"][0]; ok || g.offsets["orders"][1].offset != 7 {
		t.Fatalf("offsets after delete: %v", g.offsets)
	}
	md := kmsg.NewConsumerMemberMetadata()
	md.Topics = []string{"orders"}
	g.members = map[string]*member{"m1": {metadata: md.AppendTo(nil)}}
	if m := call(t, del(1), `{"group":"g","topics":[{"name":"orders","partitions":[1]}]}`); fmt.Sprint(m["topics"]) != "[map[name:orders partitions:[map[error:86 partition:1]]]]" {
		t.Fatalf("subscribed: %v", m)
	}
	if m := call(t, del(1), `{"group":"nope","topics":[]}`); m["error"] != 69.0 {
		t.Fatalf("unknown group: %v", m)
	}
	if m := call(t, h.findCoordinator, `{"keyType":1,"keys":["tx"]}`); fmt.Sprint(m["coordinators"]) != "[map[error:53 host: key:tx nodeId:-1 port:-1]]" {
		t.Fatalf("transaction coordinator: %v", m)
	}
	if m := initPID(t, h, `{"transactionalId":"tx","producerId":-1,"producerEpoch":-1}`); m["error"] != 35.0 {
		t.Fatalf("transactional id: %v", m)
	}
	if m := initPID(t, h, `{"transactionalId":null,"producerId":-1,"producerEpoch":-1}`); m["error"] != 0.0 {
		t.Fatalf("idempotent id: %v", m)
	}
}

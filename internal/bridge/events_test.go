package bridge

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/monedula-dev/monedula-sim-bridge/v2/internal/brokersrv"
	"github.com/monedula-dev/monedula-sim-bridge/v2/internal/hostlink"
	"github.com/monedula-dev/monedula-sim-bridge/v2/internal/relay"
	"github.com/twmb/franz-go/pkg/kmsg"
)

type timeoutRecorder struct{ last time.Duration }

func (t *timeoutRecorder) Request(_ context.Context, _ hostlink.RequestMessage, timeout time.Duration) (json.RawMessage, error) {
	t.last = timeout
	return json.RawMessage(`{"error":0}`), nil
}

// A closed connection's last join is forgotten by the relay, so a later
// syncGroup on a reused id waits the default again.
func TestConnCloseReachesRelay(t *testing.T) {
	host := &timeoutRecorder{}
	r := relay.New(host)
	ev := connEvents{Link: hostlink.New(hostlink.Options{Code: code, Now: time.Now}), relay: r}
	c := brokersrv.ConnInfo{ConnID: "c1", NodeID: 1}
	send := func(req kmsg.Request) {
		t.Helper()
		req.SetVersion(5)
		if _, _, err := r.Handle(context.Background(), c, req.Key(), 5, "cli", req.AppendTo(nil)); err != nil {
			t.Fatal(err)
		}
	}
	join := kmsg.NewPtrJoinGroupRequest()
	join.SessionTimeoutMillis = 10000
	send(join)
	send(kmsg.NewPtrSyncGroupRequest())
	if host.last != 15*time.Second {
		t.Fatalf("sync after join: %v", host.last)
	}
	ev.ConnOpen("c1", 1)
	ev.ConnClose("c1")
	send(kmsg.NewPtrSyncGroupRequest())
	if host.last != 30*time.Second {
		t.Fatalf("sync after close: %v", host.last)
	}
}

// Package hostlink is the WebSocket server the engine host (the browser
// simulator) connects to. It does the Origin check, the hello/welcome
// handshake, sends ticks, relays requests with timeouts, reports
// connection events and hands the tables.* messages to the table mirror. See
// docs/protocol-v4.md and, for tables, docs/protocol-v5.md.
package hostlink

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"

	"github.com/monedula-dev/monedula-sim-bridge/v2/internal/order"
)

var (
	// ErrTimeout means the host did not answer a request in time.
	ErrTimeout = errors.New("hostlink: request timed out")
	// ErrNoHost means no host is paired, or it went away while waiting.
	ErrNoHost = errors.New("hostlink: no engine host paired")
)

const (
	defaultTick  = 1200 * time.Millisecond
	helloTimeout = 10 * time.Second
	writeTimeout = 5 * time.Second
	// readLimit is generous because a Fetch answer can carry many records.
	readLimit = 64 << 20
	// preHelloReadLimit caps what an unauthenticated socket can make us
	// buffer; a hello is well under 1 KiB.
	preHelloReadLimit = 4 << 10
	// tablesPrefix starts every table message type (protocol v5).
	tablesPrefix = "tables."
	// lightningPrefix starts every Lightning message type (protocol v5,
	// additive).
	lightningPrefix = "lightning."
	// busyReason is the close reason for a second host while one is paired.
	busyReason = "busy"
)

var allowedOrigins = map[string]bool{
	"https://monedula.dev":     true,
	"https://www.monedula.dev": true,
	"http://localhost:4321":    true,
	"http://127.0.0.1:4321":    true,
}

// Options configures a Link.
type Options struct {
	Code          string
	BridgeVersion string
	BasePort      int
	// Tick is the tick interval; zero means 1200 ms.
	Tick time.Duration
	// Now is kept for the plan's interface; this package does not use it.
	Now func() time.Time
	// Tables lets the bridge pair at version 5 with "tables": true when the
	// host's hello offers maxProtocolVersion 5 (false: --no-tables).
	Tables bool
	// Lightning adds "lightning": true to a version 5 welcome: the bridge
	// serves Lightning Tables' query API (false: --no-lightning or
	// --no-tables).
	Lightning bool
}

type result struct {
	body json.RawMessage
	err  error
}

// session is one paired host socket.
type session struct {
	link   *Link
	conn   *websocket.Conn
	ctx    context.Context
	cancel context.CancelFunc
	ticks  sync.WaitGroup
	// version is the negotiated protocol version (4, or 5 with tables).
	version int
	// lightning: the welcome said "lightning" (version 5 only).
	lightning bool
	// apiTables: the hello offered served API tables and the welcome said
	// so; a cluster message's apis is read only then.
	apiTables bool
}

// Link is the bridge's side of the host WebSocket.
type Link struct {
	opts    Options
	cluster chan ClusterMessage

	mu       sync.Mutex
	sess     *session
	pending  map[int64]chan result
	nextID   int64
	unpaired []func()
	// onTopics gets a cluster message's topic list as it is read, before any
	// later response, so no request resolves a topic id the host no longer
	// serves.
	onTopics func([]TopicID)
	// onTables gets every tables.* message, in the read loop, in order.
	onTables func(typ string, data []byte)
	// onLightning gets every lightning.* message, in the read loop, in order.
	onLightning func(typ string, data []byte)
	// unpairing is true while a departed host's OnUnpaired callbacks run;
	// the pairing slot stays taken until they finish (R15b).
	unpairing bool
	closed    bool
	socks     map[*session]struct{}
	wg        sync.WaitGroup

	// writeFrame writes one text frame; tests replace it.
	writeFrame func(ctx context.Context, c *websocket.Conn, b []byte) error
}

// New returns a Link that is not yet serving; mount Handler on a listener.
func New(opts Options) *Link {
	if opts.Tick <= 0 {
		opts.Tick = defaultTick
	}
	return &Link{
		opts:    opts,
		cluster: make(chan ClusterMessage, 1),
		pending: map[int64]chan result{},
		socks:   map[*session]struct{}{},
		writeFrame: func(ctx context.Context, c *websocket.Conn, b []byte) error {
			return c.Write(ctx, websocket.MessageText, b)
		},
	}
}

// Handler is the HTTP handler that upgrades host sockets.
func (l *Link) Handler() http.Handler { return http.HandlerFunc(l.serve) }

// Paired reports whether a host is paired.
func (l *Link) Paired() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.sess != nil
}

// SlotFree reports whether a new host can pair now: none is paired and a
// departed host's unpair, OnUnpaired callbacks included, has finished.
// Paired turns false before that (R15b), so a hello sent between the two is
// refused with 1008 "busy".
func (l *Link) SlotFree() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return !l.slotTaken()
}

// Cluster delivers the host's cluster messages. The channel holds one message;
// a newer one replaces an unread older one, so the read loop never blocks.
func (l *Link) Cluster() <-chan ClusterMessage { return l.cluster }

// OnUnpaired registers a callback run when a paired host goes away, after every
// in-flight Request has been failed with ErrNoHost. Several callbacks may be
// registered; they run in registration order on the host's read goroutine.
func (l *Link) OnUnpaired(f func()) {
	l.mu.Lock()
	l.unpaired = append(l.unpaired, f)
	l.mu.Unlock()
}

// OnTopics registers the callback that gets each cluster message's topic
// list (when the host sends one), in the read loop, in message order.
func (l *Link) OnTopics(f func([]TopicID)) {
	l.mu.Lock()
	l.onTopics = f
	l.mu.Unlock()
}

// OnTables registers the callback that gets every tables.* message (type
// and raw JSON) in the read loop, in message order, before any later
// message is read. Without one the messages are ignored.
func (l *Link) OnTables(f func(typ string, data []byte)) {
	l.mu.Lock()
	l.onTables = f
	l.mu.Unlock()
}

// OnLightning registers the callback that gets every lightning.* message
// (type and raw JSON) from a host paired at version 5 whose welcome said
// lightning, in the read loop, in message order. Without one the messages
// are ignored.
func (l *Link) OnLightning(f func(typ string, data []byte)) {
	l.mu.Lock()
	l.onLightning = f
	l.mu.Unlock()
}

// ConnOpen tells the host a client connected. No-op while unpaired.
func (l *Link) ConnOpen(connID string, nodeID int) {
	l.notify(ConnOpenMessage{Type: TypeConnOpen, ConnID: connID, NodeID: nodeID})
}

// ConnClient reports a client's id and software. No-op while unpaired.
func (l *Link) ConnClient(connID, clientID, softwareName, softwareVersion string) {
	l.notify(ConnClientMessage{Type: TypeConnClient, ConnID: connID, ClientID: clientID,
		SoftwareName: softwareName, SoftwareVersion: softwareVersion})
}

// ConnClose tells the host a client connection closed. No-op while unpaired.
func (l *Link) ConnClose(connID string) {
	l.notify(ConnCloseMessage{Type: TypeConnClose, ConnID: connID})
}

func (l *Link) notify(v any) {
	l.mu.Lock()
	s := l.sess
	l.mu.Unlock()
	if s != nil {
		s.write(v)
	}
}

// Request relays req to the host. The Link sets Type and ID. timeout bounds
// both the write and the wait for the answer. With ExpectResponse false it
// returns (nil, nil) once sent. Otherwise it returns
// the host's response body, ErrTimeout after timeout, ErrNoHost when no host is
// paired or it disconnects, or ctx's error if ctx ends first. A late answer to
// a request that already returned is dropped.
func (l *Link) Request(ctx context.Context, req RequestMessage, timeout time.Duration) (json.RawMessage, error) {
	// A connection's requests reach the host in the order the client sent
	// them, even when the broker server handles them concurrently: wait for
	// the earlier ones, and let the next one go once this one is written (or
	// failed to be).
	order.Wait(ctx)
	released := false
	release := func() {
		if !released {
			released = true
			order.Release(ctx)
		}
	}
	defer release()
	l.mu.Lock()
	s := l.sess
	if s == nil {
		l.mu.Unlock()
		return nil, ErrNoHost
	}
	l.nextID++
	req.Type = TypeRequest
	req.ID = l.nextID
	var ch chan result
	if req.ExpectResponse {
		ch = make(chan result, 1)
		l.pending[req.ID] = ch
	}
	l.mu.Unlock()

	// The write runs on its own goroutine so a host that stopped reading
	// cannot hold the caller past its deadline or ctx (R15a); the write
	// itself stays bounded by writeTimeout and closes the socket on failure.
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	sent := make(chan bool, 1)
	go func() { sent <- s.write(req) }()
	select {
	case ok := <-sent:
		release()
		if !ok {
			l.drop(req.ID)
			return nil, ErrNoHost
		}
	case <-timer.C:
		l.drop(req.ID)
		return nil, ErrTimeout
	case <-ctx.Done():
		l.drop(req.ID)
		return nil, ctx.Err()
	}
	if !req.ExpectResponse {
		return nil, nil
	}
	select {
	case r := <-ch:
		return r.body, r.err
	case <-timer.C:
		l.drop(req.ID)
		return nil, ErrTimeout
	case <-ctx.Done():
		l.drop(req.ID)
		return nil, ctx.Err()
	}
}

func (l *Link) drop(id int64) {
	l.mu.Lock()
	delete(l.pending, id)
	l.mu.Unlock()
}

// write sends one JSON text frame; a failure closes the socket so the read
// loop unpairs. It reports whether the frame was sent.
func (s *session) write(v any) bool {
	b, err := json.Marshal(v)
	if err != nil {
		return false
	}
	ctx, cancel := context.WithTimeout(s.ctx, writeTimeout)
	defer cancel()
	if err := s.link.writeFrame(ctx, s.conn, b); err != nil {
		s.conn.CloseNow()
		return false
	}
	return true
}

func (l *Link) serve(w http.ResponseWriter, r *http.Request) {
	// Exact match on the full header; a missing Origin is refused too.
	if !allowedOrigins[r.Header.Get("Origin")] {
		http.Error(w, "origin not allowed", http.StatusForbidden)
		return
	}
	l.mu.Lock()
	closed := l.closed
	l.mu.Unlock()
	if closed {
		http.Error(w, "bridge is shutting down", http.StatusServiceUnavailable)
		return
	}
	// Origin was checked above, so skip the library's own check.
	c, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
	if err != nil {
		return
	}
	c.SetReadLimit(preHelloReadLimit)
	defer c.CloseNow()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := &session{link: l, conn: c, ctx: ctx, cancel: cancel}
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return
	}
	taken := l.slotTaken()
	l.socks[s] = struct{}{}
	l.wg.Add(1)
	l.mu.Unlock()
	defer func() {
		l.mu.Lock()
		delete(l.socks, s)
		l.mu.Unlock()
		l.wg.Done()
	}()
	if taken {
		// A second host while one is paired: upgraded first, because a
		// browser cannot read an HTTP status and would show "no bridge"
		// (M1-R11), then closed with no message.
		l.busy(s)
		return
	}

	if !l.handshake(s) {
		return
	}
	s.ticks.Add(1)
	go l.tickLoop(s)
	l.readLoop(s)
	l.unpair(s)
}

// handshake reads hello and, on success, claims the pairing and sends welcome.
func (l *Link) handshake(s *session) bool {
	rctx, rcancel := context.WithTimeout(s.ctx, helloTimeout)
	_, data, err := s.conn.Read(rctx)
	rcancel()
	if err != nil {
		return false
	}
	var env Envelope
	if json.Unmarshal(data, &env) != nil || env.Type != TypeHello {
		s.conn.Close(websocket.StatusPolicyViolation, "expected hello")
		return false
	}
	var hello HelloMessage
	if json.Unmarshal(data, &hello) != nil {
		s.conn.Close(websocket.StatusPolicyViolation, "bad hello")
		return false
	}
	// Version is checked before token.
	if hello.ProtocolVersion != ProtocolVersion {
		l.refuse(s, ReasonVersion)
		return false
	}
	if subtle.ConstantTimeCompare([]byte(hello.Token), []byte(l.opts.Code)) != 1 {
		l.refuse(s, ReasonToken)
		return false
	}

	l.mu.Lock()
	if l.slotTaken() || l.closed {
		l.mu.Unlock()
		l.busy(s)
		return false
	}
	l.sess = s
	// Version 5 (tables) only when the host offers it and tables are on;
	// otherwise version 4, exactly as before.
	s.version = ProtocolVersion
	if l.opts.Tables && hello.MaxProtocolVersion >= TablesProtocolVersion {
		s.version = TablesProtocolVersion
		s.lightning = l.opts.Lightning
	}
	// Served API tables at either version, only when the host offers them.
	s.apiTables = hello.APITables
	// Welcome goes out under the lock so no request or conn event can overtake it.
	ok := s.write(WelcomeMessage{Type: TypeWelcome, ProtocolVersion: s.version,
		BridgeVersion: l.opts.BridgeVersion, BasePort: l.opts.BasePort, TickMs: int(l.opts.Tick / time.Millisecond), ControlBatches: true,
		Tables: s.version >= TablesProtocolVersion, Lightning: s.lightning, APITables: s.apiTables})
	l.mu.Unlock()
	if !ok {
		l.unpair(s)
		return false
	}
	// Paired: raise the limit before the read loop starts.
	s.conn.SetReadLimit(readLimit)
	return true
}

// slotTaken reports whether a host is paired or a departed one is still being
// cleaned up. Callers hold l.mu.
func (l *Link) slotTaken() bool { return l.sess != nil || l.unpairing }

// busy closes a socket that lost the pairing slot to another host: close
// code 1008 with reason "busy" and no message before it.
func (l *Link) busy(s *session) {
	s.conn.Close(websocket.StatusPolicyViolation, busyReason)
}

func (l *Link) refuse(s *session, reason string) {
	s.write(RefusedMessage{Type: TypeRefused, Reason: reason})
	s.conn.Close(websocket.StatusPolicyViolation, "refused: "+reason)
}

func (l *Link) tickLoop(s *session) {
	defer s.ticks.Done()
	t := time.NewTicker(l.opts.Tick)
	defer t.Stop()
	var seq int64
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-t.C:
			seq++
			if !s.write(TickMessage{Type: TypeTick, Seq: seq}) {
				return
			}
		}
	}
}

func (l *Link) readLoop(s *session) {
	for {
		_, data, err := s.conn.Read(s.ctx)
		if err != nil {
			return
		}
		var env Envelope
		if json.Unmarshal(data, &env) != nil {
			continue
		}
		switch env.Type {
		case TypeCluster:
			var m ClusterMessage
			if json.Unmarshal(data, &m) != nil {
				continue
			}
			if !s.apiTables {
				// A host that was not told the bridge serves API tables
				// gets the Kafka table, as from a 2.0.x bridge.
				m.APIs = nil
			}
			if m.Topics != nil {
				l.mu.Lock()
				f := l.onTopics
				l.mu.Unlock()
				if f != nil {
					f(m.Topics)
				}
			}
			l.pushCluster(m)
		case TypeResponse:
			var m ResponseMessage
			if json.Unmarshal(data, &m) != nil {
				continue
			}
			l.mu.Lock()
			ch, ok := l.pending[m.ID]
			delete(l.pending, m.ID)
			l.mu.Unlock()
			if ok { // unknown or already timed out ids are dropped
				ch <- result{body: m.Body}
			}
		default:
			// tables.* only from a host paired at version 5.
			if s.version >= TablesProtocolVersion && strings.HasPrefix(env.Type, tablesPrefix) {
				l.mu.Lock()
				f := l.onTables
				l.mu.Unlock()
				if f != nil {
					f(env.Type, data)
				}
			}
			// lightning.* only from a host whose welcome said lightning.
			if s.lightning && strings.HasPrefix(env.Type, lightningPrefix) {
				l.mu.Lock()
				f := l.onLightning
				l.mu.Unlock()
				if f != nil {
					f(env.Type, data)
				}
			}
		}
	}
}

// pushCluster keeps only the newest unread cluster message. Only the read
// goroutine sends, so the drain-then-send cannot block.
func (l *Link) pushCluster(m ClusterMessage) {
	for {
		select {
		case l.cluster <- m:
			return
		default:
		}
		select {
		case <-l.cluster:
		default:
		}
	}
}

// unpair ends s's pairing: fails every waiter, stops the ticks, drops an
// unread cluster message, then runs the OnUnpaired callbacks. The pairing slot
// stays taken until the callbacks return. Safe to call more than once.
func (l *Link) unpair(s *session) {
	l.mu.Lock()
	if l.sess != s {
		l.mu.Unlock()
		s.cancel()
		return
	}
	l.sess = nil
	l.unpairing = true
	waiters := l.pending
	l.pending = map[int64]chan result{}
	cbs := append([]func(){}, l.unpaired...)
	l.mu.Unlock()

	s.cancel()
	s.conn.CloseNow()
	for _, ch := range waiters {
		ch <- result{err: ErrNoHost}
	}
	s.ticks.Wait()
	// The read loop has ended, so nothing refills the channel (R15c).
	select {
	case <-l.cluster:
	default:
	}
	defer func() {
		l.mu.Lock()
		l.unpairing = false
		l.mu.Unlock()
	}()
	for _, f := range cbs {
		f()
	}
}

// Close closes every host socket, waits for their handlers (including the
// OnUnpaired callbacks) to finish and refuses later upgrades with 503.
func (l *Link) Close() {
	l.mu.Lock()
	l.closed = true
	all := make([]*session, 0, len(l.socks))
	for s := range l.socks {
		all = append(all, s)
	}
	l.mu.Unlock()
	for _, s := range all {
		s.conn.CloseNow()
	}
	l.wg.Wait()
}

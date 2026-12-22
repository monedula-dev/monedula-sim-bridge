// Package brokersrv runs one loopback TCP listener per simulated broker,
// speaks Kafka framing and headers, answers ApiVersions locally and hands
// every other supported request to a RequestHandler.
package brokersrv

import (
	"context"
	"errors"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// Broker is one simulated broker as reported by the host.
type Broker struct {
	NodeID int
	Alive  bool
}

// ConnInfo identifies a client connection.
type ConnInfo struct {
	ConnID string
	NodeID int
}

// RequestHandler handles every supported request except ApiVersions. body is
// the request without its header; resp is returned without a response header.
// respond=false means write nothing (Produce acks=0). Handle may block for
// seconds; requests on one connection are handled one at a time.
type RequestHandler interface {
	Handle(ctx context.Context, c ConnInfo, key int16, version int16, clientID string, body []byte) (resp []byte, respond bool, err error)
}

// ConnEvents receives connection lifecycle events. *hostlink.Link satisfies it.
type ConnEvents interface {
	ConnOpen(connID string, nodeID int)
	ConnClient(connID, clientID, softwareName, softwareVersion string)
	ConnClose(connID string)
}

// Options configures a Server.
type Options struct {
	BasePort int
	Handler  RequestHandler
	Events   ConnEvents
	// OnError receives listener bind errors; nil ignores them.
	OnError func(error)
	// Logf receives notes on a served API table (apitables.go): the rows
	// it leaves out or cuts, and each change of table; nil discards them.
	Logf func(format string, args ...any)
}

type noEvents struct{}

func (noEvents) ConnOpen(string, int)         {}
func (noEvents) ConnClient(_, _, _, _ string) {}
func (noEvents) ConnClose(string)             {}

type listener struct {
	ln    net.Listener
	conns map[*conn]struct{}
}

// Server owns the per-broker listeners.
type Server struct {
	opts Options
	ev   ConnEvents

	mu        sync.Mutex
	closed    bool
	listeners map[int]*listener
	// draining holds drained listeners that still have connections, so
	// Close can reach them.
	draining map[*listener]struct{}
	nextConn int
	wg       sync.WaitGroup

	// txnVersion is the transaction.version the host's setup finalizes and
	// featuresEpoch the FinalizedFeaturesEpoch ApiVersions reports, raised
	// at every change so clients read the features again (protocol v4).
	txnVersion    atomic.Int32
	featuresEpoch atomic.Int64

	// apis is the host's served API table, nil for the Kafka 4.4 table;
	// tableIn is the table the host last sent, so the same one again is
	// not built (or logged) again. tableMu orders SetAPITable calls.
	apis    atomic.Pointer[apiSet]
	tableMu sync.Mutex
	tableIn *APITable
	logf    func(format string, args ...any)
}

// SetTransactionVersion records the transaction.version the host's setup
// finalizes (the cluster message); a change raises the features epoch.
func (s *Server) SetTransactionVersion(v int) {
	if v < 0 || v > transactionVersionMax {
		v = 0
	}
	if s.txnVersion.Swap(int32(v)) != int32(v) {
		s.featuresEpoch.Add(1)
	}
}

// features is what ApiVersions reports of the host's setup now.
func (s *Server) features() featureLevels {
	return featureLevels{txnVersion: int16(s.txnVersion.Load()), epoch: s.featuresEpoch.Load(), apis: s.apis.Load()}
}

// New creates a Server with no listeners; call Apply to open them.
func New(opts Options) *Server {
	ev := opts.Events
	if ev == nil {
		ev = noEvents{}
	}
	logf := opts.Logf
	if logf == nil {
		logf = func(string, ...any) {}
	}
	return &Server{opts: opts, ev: ev, listeners: map[int]*listener{}, draining: map[*listener]struct{}{}, logf: logf}
}

// Apply opens listeners for alive brokers on 127.0.0.1:BasePort+NodeID-1 and
// closes, together with their connections, every listener whose broker is
// dead or absent. It is idempotent.
func (s *Server) Apply(brokers []Broker) {
	want := map[int]bool{}
	for _, b := range brokers {
		if b.Alive && b.NodeID >= 1 {
			want[b.NodeID] = true
		}
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	var drop []*listener
	for id, l := range s.listeners {
		if !want[id] {
			delete(s.listeners, id)
			drop = append(drop, l)
		}
	}
	var errs []error
	for id := range want {
		if _, ok := s.listeners[id]; ok {
			continue
		}
		ln, err := net.Listen("tcp", "127.0.0.1:"+strconv.Itoa(s.opts.BasePort+id-1))
		if err != nil {
			errs = append(errs, err)
			continue
		}
		l := &listener{ln: ln, conns: map[*conn]struct{}{}}
		s.listeners[id] = l
		s.wg.Add(1)
		go s.accept(id, l)
	}
	var conns []*conn
	for _, l := range drop {
		l.ln.Close()
		for c := range l.conns {
			conns = append(conns, c)
		}
	}
	s.mu.Unlock()

	for _, c := range conns {
		c.shutdown()
	}
	if s.opts.OnError != nil {
		for _, err := range errs {
			s.opts.OnError(err)
		}
	}
}

// Close closes every listener and connection and waits for connection
// goroutines to finish. It is idempotent.
func (s *Server) Close() {
	s.mu.Lock()
	s.closed = true
	var conns []*conn
	for id, l := range s.listeners {
		delete(s.listeners, id)
		l.ln.Close()
		for c := range l.conns {
			conns = append(conns, c)
		}
	}
	for l := range s.draining {
		delete(s.draining, l)
		for c := range l.conns {
			conns = append(conns, c)
		}
	}
	s.mu.Unlock()
	for _, c := range conns {
		c.shutdown()
	}
	s.wg.Wait()
}

func (s *Server) accept(nodeID int, l *listener) {
	defer s.wg.Done()
	var delay time.Duration
	for {
		nc, err := l.ln.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			// Anything else (e.g. out of file descriptors) may pass:
			// back off like net/http, 5 ms doubling to 1 s, and retry.
			if delay == 0 {
				delay = 5 * time.Millisecond
			} else {
				delay = min(2*delay, time.Second)
			}
			time.Sleep(delay)
			continue
		}
		delay = 0
		s.mu.Lock()
		if s.closed || s.listeners[nodeID] != l {
			s.mu.Unlock()
			nc.Close()
			continue
		}
		s.nextConn++
		c := newConn(s, l, nc, ConnInfo{ConnID: "c" + strconv.Itoa(s.nextConn), NodeID: nodeID})
		l.conns[c] = struct{}{}
		s.wg.Add(1)
		s.mu.Unlock()
		go c.serve()
	}
}

func (s *Server) forget(l *listener, c *conn) {
	s.mu.Lock()
	delete(l.conns, c)
	if len(l.conns) == 0 {
		delete(s.draining, l)
	}
	s.mu.Unlock()
}

// Drain closes every listener at once (new connections are refused) and every
// idle connection. A connection busy in Handle keeps its ctx, writes its
// response and then closes. Apply may open listeners again afterwards; Close
// still ends draining connections. ConnClose fires once per connection as
// usual.
func (s *Server) Drain() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	var conns []*conn
	for id, l := range s.listeners {
		delete(s.listeners, id)
		l.ln.Close()
		if len(l.conns) > 0 {
			s.draining[l] = struct{}{}
		}
		for c := range l.conns {
			conns = append(conns, c)
		}
	}
	s.mu.Unlock()
	for _, c := range conns {
		c.drain()
	}
}

package brokersrv

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"

	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/monedula-dev/monedula-sim-bridge/v2/internal/order"
)

// maxFrame is the largest request frame accepted; larger closes the conn. A
// served API table may set a lower cap (featureLevels.frameLimit).
const maxFrame = 100 << 20

// frameChunk is the initial frame buffer; it grows as the body arrives.
const frameChunk = 64 << 10

// maxInFlight is how many requests of one connection are handled at once.
// A client pipelines up to its max.in.flight (librdkafka: up to a million
// without idempotence); past this the read loop stops reading, as a broker
// stops reading a muted channel, and TCP pushes back on the client.
const maxInFlight = 64

type conn struct {
	srv  *Server
	l    *listener
	nc   net.Conn
	info ConnInfo

	ctx    context.Context
	cancel context.CancelFunc

	shutOnce  sync.Once
	sawClient bool

	// mu guards inFlight (requests read and not yet answered) and draining
	// (close once the in-flight responses are written, see Server.Drain).
	mu       sync.Mutex
	inFlight int
	draining bool
}

func newConn(s *Server, l *listener, nc net.Conn, info ConnInfo) *conn {
	ctx, cancel := context.WithCancel(context.Background())
	return &conn{srv: s, l: l, nc: nc, info: info, ctx: ctx, cancel: cancel}
}

// shutdown closes the socket and cancels in-flight handling. Safe from any goroutine.
func (c *conn) shutdown() {
	c.shutOnce.Do(func() {
		c.cancel()
		c.nc.Close()
	})
}

// drain closes an idle connection now, or a busy one right after it writes
// its in-flight responses. The handlers' ctx is not cancelled.
func (c *conn) drain() {
	c.mu.Lock()
	c.draining = true
	busy := c.inFlight > 0
	c.mu.Unlock()
	if !busy {
		c.shutdown()
	}
}

// begin counts a request in; false means the connection is draining and must close.
func (c *conn) begin() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.draining {
		return false
	}
	c.inFlight++
	return true
}

// end counts a written response out; false means a drain arrived and nothing
// is left in flight, so the connection must close.
func (c *conn) end() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.inFlight--
	return !c.draining || c.inFlight > 0
}

// slot is one request's place in the connection's response order.
type slot struct {
	done     chan struct{}
	resp     []byte
	respond  bool
	ok       bool
	corr     int32
	flexible bool
}

// serve runs the read loop. Requests are handled concurrently, up to
// maxInFlight, and reach the host in the order they were read (package
// order); responses are written in that order too, as Kafka requires.
// Events.ConnClose fires exactly once, when it returns (every close path ends
// here).
func (c *conn) serve() {
	defer c.srv.wg.Done()
	c.srv.ev.ConnOpen(c.info.ConnID, c.info.NodeID)
	defer func() {
		c.shutdown()
		c.srv.forget(c.l, c)
		c.srv.ev.ConnClose(c.info.ConnID)
	}()

	// The writer holds the slot it waits on, the channel the rest: maxInFlight in all.
	slots := make(chan *slot, maxInFlight-1)
	written := make(chan struct{})
	go c.writeInOrder(slots, written)
	defer func() {
		close(slots)
		<-written
	}()

	var prev <-chan struct{}
	for {
		var szb [4]byte
		if _, err := io.ReadFull(c.nc, szb[:]); err != nil {
			return
		}
		size := int32(binary.BigEndian.Uint32(szb[:]))
		if size <= 0 || size > c.srv.features().frameLimit() {
			return
		}
		frame, err := readFrameBody(c.nc, size)
		if err != nil {
			return
		}
		if !c.begin() {
			return
		}
		s := &slot{done: make(chan struct{})}
		var ctx context.Context
		ctx, prev = order.New(c.ctx, prev)
		run, ok := c.prepare(frame, s)
		if !ok {
			// Malformed: answer nothing more, close once the earlier ones are out.
			s.ok = false
			close(s.done)
			order.Release(ctx)
			slots <- s
			return
		}
		select {
		case slots <- s:
		case <-c.ctx.Done():
			return
		}
		if run == nil {
			close(s.done)
			order.Release(ctx)
			continue
		}
		go func() {
			defer close(s.done)
			defer order.Release(ctx)
			run(ctx)
		}()
	}
}

// writeInOrder writes each slot's response as soon as it and every slot
// before it is done. A failed handler or write closes the connection; a
// drain closes it after the last in-flight response.
func (c *conn) writeInOrder(slots <-chan *slot, written chan<- struct{}) {
	defer close(written)
	for s := range slots {
		select {
		case <-s.done:
		case <-c.ctx.Done():
			c.drainSlots(slots)
			return
		}
		if !s.ok || (s.respond && !c.write(s.corr, s.flexible, s.resp)) {
			c.shutdown()
			c.drainSlots(slots)
			return
		}
		if !c.end() {
			c.shutdown()
			c.drainSlots(slots)
			return
		}
	}
}

// drainSlots empties the queue after a close so the read loop never blocks on it.
func (c *conn) drainSlots(slots <-chan *slot) {
	for range slots {
	}
}

// readFrameBody reads a size-byte frame body. The buffer grows with the data
// that arrives, so a header alone cannot reserve up to maxFrame bytes.
func readFrameBody(r io.Reader, size int32) ([]byte, error) {
	var buf bytes.Buffer
	buf.Grow(int(min(size, frameChunk)))
	if _, err := io.CopyN(&buf, r, int64(size)); err != nil {
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return nil, err
	}
	return buf.Bytes(), nil
}

type header struct {
	key, version int16
	corr         int32
	clientID     string
	flexible     bool
	// belowMin: a version advertised but below the key's minimum (Produce,
	// KAFKA-18659); see conn.prepare.
	belowMin bool
}

// parseHeader decodes the request header and returns the remaining body.
// ok=false means the frame is malformed or names an unsupported key/version.
func parseHeader(frame []byte) (h header, body []byte, ok bool) {
	return parseHeaderFor(frame, featureLevels{})
}

// parseHeaderFor is parseHeader against the table and maxima the host's
// setup advertises now (a served API table, or the Kafka table with maxFor:
// EndTxn and TxnOffsetCommit v5 at transaction version 2).
func parseHeaderFor(frame []byte, f featureLevels) (h header, body []byte, ok bool) {
	if len(frame) < 10 {
		return h, nil, false
	}
	h.key = int16(binary.BigEndian.Uint16(frame[0:]))
	h.version = int16(binary.BigEndian.Uint16(frame[2:]))
	h.corr = int32(binary.BigEndian.Uint32(frame[4:]))
	idLen := int(int16(binary.BigEndian.Uint16(frame[8:])))
	p := 10
	switch {
	case idLen == -1:
	case idLen < -1 || p+idLen > len(frame):
		return h, nil, false
	default:
		h.clientID = string(frame[p : p+idLen])
		p += idLen
	}

	e, known := lookupAPI(h.key, f)
	if !known || h.version < 0 {
		return h, nil, false
	}
	if h.key == apiVersionsKey && h.version > e.Max {
		// Future version: layout unknown, body ignored (answered with v0 + error 35).
		return h, nil, true
	}
	if h.version < e.advertisedMin() || h.version > maxFor(e, f) {
		return h, nil, false
	}
	h.belowMin = h.version < e.Min
	req := kmsg.RequestForKey(h.key)
	if req == nil {
		return h, nil, false
	}
	req.SetVersion(h.version)
	h.flexible = req.IsFlexible()
	if h.flexible {
		n, w := binary.Uvarint(frame[p:])
		if w <= 0 {
			return h, nil, false
		}
		p += w
		for i := uint64(0); i < n; i++ {
			_, w = binary.Uvarint(frame[p:]) // tag
			if w <= 0 {
				return h, nil, false
			}
			p += w
			sz, w := binary.Uvarint(frame[p:])
			if w <= 0 || sz > uint64(len(frame)-p-w) {
				return h, nil, false
			}
			p += w + int(sz)
		}
	}
	return h, frame[p:], true
}

// prepare parses one request frame in read order: the header, the client
// report (ConnClient fires once, for the first request that carries a client
// id) and ApiVersions, which is answered here. It returns the handler call to
// run concurrently, nil when the slot is already answered, and false for a
// malformed frame, which closes the connection.
func (c *conn) prepare(frame []byte, s *slot) (run func(context.Context), ok bool) {
	f := c.srv.features()
	h, body, ok := parseHeaderFor(frame, f)
	if !ok {
		return nil, false
	}
	s.corr, s.flexible = h.corr, h.flexible

	var swName, swVersion string
	// An ApiVersions version above our max is answered with error 35 and
	// retried by the client at a supported version; that retry, not this
	// request, reports the client (R6).
	tooHigh := false
	if h.key == apiVersionsKey {
		e, _ := lookupAPI(apiVersionsKey, f)
		tooHigh = h.version > e.Max
		if h.version >= 3 && !tooHigh {
			req := kmsg.NewPtrApiVersionsRequest()
			req.Version = h.version
			if err := req.ReadFrom(body); err != nil {
				return nil, false
			}
			swName, swVersion = req.ClientSoftwareName, req.ClientSoftwareVersion
		}
	}

	if !c.sawClient && h.clientID != "" && !tooHigh {
		c.sawClient = true
		c.srv.ev.ConnClient(c.info.ConnID, h.clientID, swName, swVersion)
	}

	if h.key == apiVersionsKey {
		// ApiVersions responses always use response header v0 (no tags).
		s.resp, s.respond, s.ok, s.flexible = apiVersionsResponse(h.version, f), true, true, false
		return nil, true
	}

	if h.belowMin {
		// Produce below its minimum, advertised only for KAFKA-18659. Under
		// a served table (the Iggy gateway's rule) acks=0 is read and
		// dropped: no response, nothing relayed; any other acks closes the
		// connection. The Kafka table closes it whatever the acks, as
		// Kafka 4.4.0 does (apiversions.go).
		if !f.served() || h.key != produceKey {
			return nil, false
		}
		req := kmsg.NewPtrProduceRequest()
		req.Version = h.version
		if err := req.ReadFrom(body); err != nil || req.Acks != 0 {
			return nil, false
		}
		s.respond, s.ok = false, true
		return nil, true
	}

	if c.srv.opts.Handler == nil {
		return nil, false
	}
	return func(ctx context.Context) {
		resp, respond, err := c.srv.opts.Handler.Handle(ctx, c.info, h.key, h.version, h.clientID, body)
		s.resp, s.respond, s.ok = resp, respond, err == nil
	}, true
}

func (c *conn) write(corr int32, flexibleHeader bool, body []byte) bool {
	n := 4 + len(body)
	if flexibleHeader {
		n++
	}
	buf := make([]byte, 0, 4+n)
	buf = binary.BigEndian.AppendUint32(buf, uint32(n))
	buf = binary.BigEndian.AppendUint32(buf, uint32(corr))
	if flexibleHeader {
		buf = append(buf, 0)
	}
	buf = append(buf, body...)
	_, err := c.nc.Write(buf)
	return err == nil
}

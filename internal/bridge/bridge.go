// Package bridge wires the host link, the relay, the per-broker listeners
// and the table listeners into one runnable bridge. main and the end-to-end
// tests both use it.
package bridge

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/monedula-dev/monedula-sim-bridge/internal/brokersrv"
	"github.com/monedula-dev/monedula-sim-bridge/internal/hostlink"
	"github.com/monedula-dev/monedula-sim-bridge/internal/relay"
	"github.com/monedula-dev/monedula-sim-bridge/internal/tables"
)

var (
	_ brokersrv.ConnEvents     = connEvents{}
	_ relay.Requester          = (*hostlink.Link)(nil)
	_ brokersrv.RequestHandler = (*relay.Relay)(nil)
)

// Options configures a Bridge.
type Options struct {
	// WSPort is the WebSocket port on 127.0.0.1; 0 picks a free one.
	WSPort int
	// BasePort is the first client port; broker N listens on BasePort+N-1.
	BasePort int
	// Code is the pairing code.
	Code string
	// Version is the bridge version sent in welcome.
	Version string
	// Tick is the tick interval; zero means 1200 ms.
	Tick time.Duration
	// Log receives listener errors; nil discards them.
	Log io.Writer

	// NoTables keeps the table listeners closed and welcome without
	// "tables" (--no-tables): Kafka only.
	NoTables bool
	// CatalogPort and S3Port are the Iceberg REST catalog's and the S3
	// subset's ports on 127.0.0.1; 0 picks a free one.
	CatalogPort int
	S3Port      int
	// TablesMaxBytes caps the table mirror; 0 means the default (256 MiB),
	// negative no cap.
	TablesMaxBytes int64
}

// Bridge is a configured, bound bridge. Call Run once.
type Bridge struct {
	opts Options
	ln   net.Listener
	link *hostlink.Link
	srv  *brokersrv.Server
	// mirror and tables serve the simulator's Iceberg tables (nil with
	// NoTables).
	mirror *tables.Mirror
	tables *tables.Server

	// applyMu orders cluster applies against the unpair cleanup.
	applyMu sync.Mutex
}

// New binds the WebSocket listener on 127.0.0.1:WSPort and builds the parts.
// No client listener opens until a paired host sends a cluster message.
func New(opts Options) (*Bridge, error) {
	log := opts.Log
	if log == nil {
		log = io.Discard
	}
	ln, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(opts.WSPort)))
	if err != nil {
		return nil, err
	}
	link := hostlink.New(hostlink.Options{Code: opts.Code, BridgeVersion: opts.Version, BasePort: opts.BasePort, Tick: opts.Tick, Now: time.Now,
		Tables: !opts.NoTables})
	rl := relay.New(link)
	srv := brokersrv.New(brokersrv.Options{
		BasePort: opts.BasePort,
		Handler:  rl,
		Events:   connEvents{Link: link, relay: rl},
		OnError:  func(err error) { fmt.Fprintf(log, "monedula-sim-bridge: %v\n", err) },
	})
	b := &Bridge{opts: opts, ln: ln, link: link, srv: srv}
	if !opts.NoTables {
		b.mirror = tables.NewMirror(tables.MirrorOptions{MaxBytes: opts.TablesMaxBytes,
			Logf: func(format string, args ...any) { fmt.Fprintf(log, "monedula-sim-bridge: "+format+"\n", args...) }})
		b.tables = tables.NewServer(tables.ServerOptions{CatalogPort: opts.CatalogPort, S3Port: opts.S3Port,
			Mirror: b.mirror, Paired: link.Paired})
		// The tables.* messages, in order, on the host's read loop. The
		// listeners open once a paired host's catalog lists a table.
		link.OnTables(func(typ string, data []byte) {
			if b.mirror.Apply(typ, data) != nil || typ != tables.TypeCatalog || !b.mirror.HasTables() || b.tables.IsOpen() {
				return
			}
			if err := b.tables.Open(); err != nil {
				fmt.Fprintf(log, "monedula-sim-bridge: table listeners: %v\n", err)
			}
		})
	}
	// The served topics' ids, as each cluster message lists them.
	link.OnTopics(func(ts []hostlink.TopicID) {
		m := make(map[string]string, len(ts))
		for _, t := range ts {
			m[t.Name] = t.TopicID
		}
		rl.SetTopics(m)
	})
	// The host left: close every listener and idle connection now; busy
	// connections write their in-flight fallback answer, then close (R17).
	// The link keeps the pairing slot taken until this returns (R15b).
	link.OnUnpaired(func() {
		b.applyMu.Lock()
		defer b.applyMu.Unlock()
		srv.Drain()
		// The table mirror goes with its host: the catalog answers 503
		// and every key NoSuchKey until a host pairs and pushes again.
		if b.mirror != nil {
			b.mirror.Drop()
		}
	})
	return b, nil
}

// connEvents passes connection events to the host link and tells the relay
// when a connection closed, so it drops what it kept for it.
type connEvents struct {
	*hostlink.Link
	relay *relay.Relay
}

func (e connEvents) ConnClose(connID string) {
	e.relay.ConnClosed(connID)
	e.Link.ConnClose(connID)
}

// Addr is the WebSocket listener address (host:port).
func (b *Bridge) Addr() string { return b.ln.Addr().String() }

// CatalogAddr and S3Addr are the table listeners' addresses, "" while they
// are closed (or with NoTables).
func (b *Bridge) CatalogAddr() string {
	if b.tables == nil {
		return ""
	}
	return b.tables.CatalogAddr()
}

func (b *Bridge) S3Addr() string {
	if b.tables == nil {
		return ""
	}
	return b.tables.S3Addr()
}

// Run serves until ctx ends, then closes the host socket, every client
// listener and connection, and the WebSocket listener. It returns nil after a
// clean shutdown and the serve error otherwise.
func (b *Bridge) Run(ctx context.Context) error {
	hs := &http.Server{Handler: b.link.Handler(), ReadHeaderTimeout: 10 * time.Second}
	serveErr := make(chan error, 1)
	go func() { serveErr <- hs.Serve(b.ln) }()

	stop := make(chan struct{})
	applied := make(chan struct{})
	go func() {
		defer close(applied)
		b.applyClusters(stop)
	}()

	var err error
	select {
	case <-ctx.Done():
	case err = <-serveErr:
	}
	hs.Close() // stops accepting upgrades; hijacked host sockets are closed below
	b.link.Close()
	close(stop)
	<-applied
	b.srv.Close()
	if b.tables != nil {
		b.tables.Close()
	}
	if errors.Is(err, http.ErrServerClosed) {
		err = nil
	}
	return err
}

// applyClusters feeds the host's cluster messages to the listeners.
func (b *Bridge) applyClusters(stop <-chan struct{}) {
	for {
		select {
		case <-stop:
			return
		case m := <-b.link.Cluster():
			brokers := make([]brokersrv.Broker, len(m.Brokers))
			for i, br := range m.Brokers {
				brokers[i] = brokersrv.Broker{NodeID: br.NodeID, Alive: br.Alive}
			}
			b.applyMu.Lock()
			// A message read just before its host left must not reopen
			// listeners after the unpair cleanup closed them.
			if b.link.Paired() {
				b.srv.SetTransactionVersion(m.TransactionVersion)
				b.srv.Apply(brokers)
			}
			b.applyMu.Unlock()
		}
	}
}

// SlotFree reports whether a new host can pair now. After a host leaves, the
// client listeners close inside the unpair cleanup and the pairing slot is
// freed only once that cleanup returns (R15b), so a host that pairs as soon
// as the listeners refuse can still be closed with 1008 "busy".
func (b *Bridge) SlotFree() bool { return b.link.SlotFree() }

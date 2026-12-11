package tables

import (
	"errors"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"
)

// Default ports (spec 6.1): beside the Kafka range (19092 up) and the
// WebSocket (19190), away from the usual 8181, 9000 and 5432.
const (
	DefaultCatalogPort = 19181
	DefaultS3Port      = 19182
)

// ServerOptions configures the catalog and S3 listeners.
type ServerOptions struct {
	// CatalogPort and S3Port are on 127.0.0.1; 0 picks a free port.
	CatalogPort int
	S3Port      int
	Mirror      *Mirror
	// Paired reports whether a host is paired; nil means always.
	Paired func() bool
}

// Server owns the two loopback listeners. They open on the first Open (a
// paired host pushed a catalog with at least one table) and stay open until
// Close; while no host is paired the catalog answers 503 and every key is
// gone, because the mirror is dropped with the host.
type Server struct {
	opts ServerOptions

	mu      sync.Mutex
	open    bool
	closed  bool
	catLn   net.Listener
	s3Ln    net.Listener
	catSrv  *http.Server
	s3Srv   *http.Server
	catPort int
	s3Port  int
	wg      sync.WaitGroup
}

// NewServer returns a server whose listeners are not open yet.
func NewServer(opts ServerOptions) *Server { return &Server{opts: opts} }

func (s *Server) ports() (int, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.catPort, s.s3Port
}

// CatalogHandler is the catalog with its security checks, for a listener on
// port (port() is read per request).
func CatalogHandler(m *Mirror, paired func() bool, catalogPort, s3Port func() int) http.Handler {
	c := &Catalog{mirror: m, paired: paired, s3Endpoint: func() string { return endpointURL(s3Port()) }}
	return guard(catalogPort, catalogRefuse, c)
}

// S3Handler is the S3 subset with its security checks.
func S3Handler(m *Mirror, s3Port func() int) http.Handler {
	s := &S3{mirror: m}
	return guard(s3Port, s.refuse, s)
}

// Open binds both listeners if they are not open yet. A bind failure closes
// whatever it bound and is returned; a later Open tries again.
func (s *Server) Open() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.open {
		return nil
	}
	if s.closed {
		return errors.New("tables: server closed")
	}
	catLn, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(s.opts.CatalogPort)))
	if err != nil {
		return err
	}
	s3Ln, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(s.opts.S3Port)))
	if err != nil {
		catLn.Close()
		return err
	}
	s.catLn, s.s3Ln = catLn, s3Ln
	s.catPort = catLn.Addr().(*net.TCPAddr).Port
	s.s3Port = s3Ln.Addr().(*net.TCPAddr).Port
	catPort := func() int { c, _ := s.ports(); return c }
	s3Port := func() int { _, p := s.ports(); return p }
	s.catSrv = &http.Server{Handler: CatalogHandler(s.opts.Mirror, s.opts.Paired, catPort, s3Port), ReadHeaderTimeout: 10 * time.Second}
	s.s3Srv = &http.Server{Handler: S3Handler(s.opts.Mirror, s3Port), ReadHeaderTimeout: 10 * time.Second}
	s.open = true
	s.wg.Add(2)
	go func() { defer s.wg.Done(); s.catSrv.Serve(catLn) }()
	go func() { defer s.wg.Done(); s.s3Srv.Serve(s3Ln) }()
	return nil
}

// IsOpen reports whether the listeners are open.
func (s *Server) IsOpen() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.open
}

// CatalogAddr and S3Addr are the bound addresses ("" until Open).
func (s *Server) CatalogAddr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.catLn == nil {
		return ""
	}
	return s.catLn.Addr().String()
}

func (s *Server) S3Addr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.s3Ln == nil {
		return ""
	}
	return s.s3Ln.Addr().String()
}

// Close closes both listeners and their connections; later Opens fail.
func (s *Server) Close() {
	s.mu.Lock()
	s.closed = true
	cat, s3 := s.catSrv, s.s3Srv
	s.open = false
	s.mu.Unlock()
	if cat != nil {
		cat.Close()
	}
	if s3 != nil {
		s3.Close()
	}
	s.wg.Wait()
}

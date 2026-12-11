package lightning

import (
	"errors"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/monedula-dev/monedula-sim-bridge/v2/internal/tables"
)

// ServerOptions configures the Lightning listener.
type ServerOptions struct {
	// Port is on 127.0.0.1; 0 picks a free port.
	Port int
	API  Options
}

// Server owns the loopback listener. It opens on the first Open (a paired
// host listed a Lightning Table) and stays open until Close; while no host
// is paired a statement answers 503.
type Server struct {
	opts ServerOptions
	api  *API

	mu     sync.Mutex
	open   bool
	closed bool
	ln     net.Listener
	srv    *http.Server
	port   int
	wg     sync.WaitGroup
}

// NewServer returns a server whose listener is not open yet.
func NewServer(opts ServerOptions) *Server {
	return &Server{opts: opts, api: NewAPI(opts.API)}
}

// Handler is the API with the request id and the Host and Origin checks
// (port() is read per request).
func Handler(api http.Handler, port func() int) http.Handler {
	return WithRequestID(tables.Guard(port, Refuse, api))
}

// Open binds the listener if it is not open yet; a later Open retries a
// failed bind.
func (s *Server) Open() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.open {
		return nil
	}
	if s.closed {
		return errors.New("lightning: server closed")
	}
	ln, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(s.opts.Port)))
	if err != nil {
		return err
	}
	s.ln = ln
	s.port = ln.Addr().(*net.TCPAddr).Port
	port := func() int {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.port
	}
	s.srv = &http.Server{Handler: Handler(s.api, port), ReadHeaderTimeout: 10 * time.Second}
	s.open = true
	s.wg.Add(1)
	go func() { defer s.wg.Done(); s.srv.Serve(ln) }()
	return nil
}

// IsOpen reports whether the listener is open.
func (s *Server) IsOpen() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.open
}

// Addr is the bound address ("" until Open).
func (s *Server) Addr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ln == nil {
		return ""
	}
	return s.ln.Addr().String()
}

// Close closes the listener and its connections; later Opens fail.
func (s *Server) Close() {
	s.mu.Lock()
	s.closed = true
	srv := s.srv
	s.open = false
	s.mu.Unlock()
	if srv != nil {
		srv.Close()
	}
	s.wg.Wait()
}

// TableOf is the table a statement names: the name after FROM (SELECT) or
// DESCRIBE, unquoted from backticks or double quotes; "" when there is none
// (SHOW TABLES, a malformed statement). Only a 202's topic_name and its
// status path use it, for a statement the tab has not answered yet: the tab
// parses the statement itself.
func TableOf(sql string) string {
	toks := words(sql)
	for i, t := range toks {
		if !t.quoted && (strings.EqualFold(t.text, "FROM") || strings.EqualFold(t.text, "DESCRIBE")) && i+1 < len(toks) {
			if n := toks[i+1]; n.ident {
				return n.text
			}
			return ""
		}
	}
	return ""
}

type word struct {
	text   string
	quoted bool // a backtick or double-quoted name
	ident  bool // a name (bare or quoted), not a string literal or symbol
}

// words splits sql into bare words, quoted names, string literals and
// symbols, enough for TableOf.
func words(sql string) []word {
	var out []word
	rs := []rune(sql)
	for i := 0; i < len(rs); {
		c := rs[i]
		switch {
		case unicode.IsSpace(c):
			i++
		case c == '\'' || c == '`' || c == '"':
			var b strings.Builder
			j := i + 1
			for j < len(rs) {
				if rs[j] == c {
					if j+1 < len(rs) && rs[j+1] == c {
						b.WriteRune(c)
						j += 2
						continue
					}
					break
				}
				b.WriteRune(rs[j])
				j++
			}
			out = append(out, word{text: b.String(), quoted: c != '\'', ident: c != '\''})
			i = j + 1
		case c == '_' || unicode.IsLetter(c) || unicode.IsDigit(c):
			j := i
			for j < len(rs) && (rs[j] == '_' || rs[j] == '$' || unicode.IsLetter(rs[j]) || unicode.IsDigit(rs[j])) {
				j++
			}
			out = append(out, word{text: string(rs[i:j]), ident: !unicode.IsDigit(c)})
			i = j
		default:
			out = append(out, word{text: string(c)})
			i++
		}
	}
	return out
}

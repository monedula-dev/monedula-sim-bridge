package tables

import (
	"net"
	"net/http"
	"strconv"
)

// guard is the security check every table route passes first (spec 11).
// HTTP on localhost is reachable from any web page the user visits, so:
//   - the Host header must be 127.0.0.1:<port> or localhost:<port>, the
//     port being the listener's own (defeats DNS rebinding);
//   - a request with an Origin header is refused (engines and CLI tools send
//     none; browsers send it on cross-origin requests), and no CORS header is
//     ever sent, so a page can neither read an answer nor preflight.
//
// refuse writes the refusal in the listener's own error shape.
func guard(port func() int, refuse func(w http.ResponseWriter, r *http.Request, msg string), next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, ok := r.Header["Origin"]; ok {
			refuse(w, r, "requests from web pages are refused (Origin header present)")
			return
		}
		if !hostAllowed(r.Host, port()) {
			refuse(w, r, "Host must be 127.0.0.1:"+strconv.Itoa(port())+" or localhost:"+strconv.Itoa(port()))
			return
		}
		next.ServeHTTP(w, r)
	})
}

func hostAllowed(host string, port int) bool {
	h, p, err := net.SplitHostPort(host)
	if err != nil || p != strconv.Itoa(port) {
		return false
	}
	return h == "127.0.0.1" || h == "localhost"
}

// Guard is guard for the other loopback HTTP listeners (the Lightning query
// API): the same Host and Origin checks, refused in the caller's error shape.
func Guard(port func() int, refuse func(w http.ResponseWriter, r *http.Request, msg string), next http.Handler) http.Handler {
	return guard(port, refuse, next)
}

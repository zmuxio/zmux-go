// Package zmuxhttp carries zmux sessions over HTTP requests, in three
// carrier kinds, each a struct whose methods are the operations on it: a
// stream carrier is one request whose body carries the up direction and
// whose response body the down direction (Streaming); a split carrier pairs
// an uplink POST and a downlink GET by a pairing field (Split); an exchange
// carrier is a sequence of short authenticated requests for paths that
// buffer or cut long ones (Exchange, with ExchangeConfig for what both ends
// agree on). Each offers Pipe and Candidate (Split also Join). On the
// server, NewHandler and NewExchangeHandler hand the carriers to a
// zmux.Listener, whose admission decides on each, and Mux serves every kind
// on one request target; Options configures them (ExchangeOptions adds the
// exchange server's own settings), and the WebSocket and HTTP/3 adapters
// share it. Redirects are followed as CheckRedirect allows.
//
// # Reverse proxies
//
// Use Streaming when every hop forwards request and response bodies at
// the same time. Disable buffering in both directions. If only the request
// body is buffered, a Split uplink can still stall. Use Exchange when a
// proxy buffers whole bodies. Set HoldTime below its response timeout and
// keep the session's keep-alive and probe intervals below its idle limits.
// Forward WebSocket upgrade headers and disable caching of carrier responses.
//
// NewMux snapshots the endpoint options. Set Next, Trusted and the split
// pairing field there for all adapters. Only trust addresses reported by
// known proxies, since the reported source determines admission limits.
// Protect public split endpoints with admission so unauthenticated first
// halves cannot occupy pairing slots while waiting for a match.
//
// When a proxy terminates TLS it can read Exchange bodies. Protect the
// upstream hop and use a shared join key where the peers have no common
// TLS exporter. Disable early data or forward the Early-Data marker so a
// 425 response can trigger a retry after the handshake.
package zmuxhttp

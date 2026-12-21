package httpx

// QUICConnKey carries the HTTP/3 connection provider through request
// middleware without changing the response writer's capabilities.
type QUICConnKey struct{}

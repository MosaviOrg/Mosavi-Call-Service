// Package res holds the outbound response structs. Unified envelope {code, msg, data}; business success or failure both return HTTP 200
// (see docs/response-codes.md); the client decides by code.
package res

// Result is the unified response envelope.
type Result[T any] struct {
	Code int    `json:"code"`
	Msg  string `json:"msg"`
	Data T      `json:"data"`
}

// CallErrorData is the convergence information attached to a business error: the client uses it to bring its local UI to the server state
// (see the error data convention in docs/response-codes.md).
type CallErrorData struct {
	CallID       string `json:"callId,omitempty"`
	State        string `json:"state,omitempty"`
	StateVersion int64  `json:"stateVersion,omitempty"`
}

// Package apicontext is the ApiContext adapter layer of the call service.
//
// Business code accesses the apicontext package of go-common uniformly through this package; this file is a thin wrapper layer
// that forwards to github.com/MosaviOrg/Mosavi-Go-Common/apicontext and keeps the existing API shape
// (the ApiContext value type, the TraceId field and the Trace()/New()/NewApiContext() signatures are unchanged).
//
// When go-common is upgraded or its implementation is replaced, only this file needs to change and business code is unaffected.
package apicontext

import (
	"context"
	"net/http"

	commonapi "github.com/MosaviOrg/Mosavi-Go-Common/apicontext"
	"github.com/gin-gonic/gin"
)

// ApiContext is the general business-side context, carrying the trace ID and the user identity.
// The TraceId field is kept for compatibility with existing readers; RootTraceId (root trace) and a structured UserAgent are added.
type ApiContext struct {
	context.Context
	inner *commonapi.ApiContext

	TraceId     string
	RootTraceId string
	UserAgent   commonapi.UserAgentInfo // structured UA (12 parsed fields + RawUserAgent)
	Pubkey      string
	DeviceID    string
}

func wrap(inner *commonapi.ApiContext) *ApiContext {
	return &ApiContext{
		Context:     inner.Context,
		inner:       inner,
		TraceId:     inner.TraceId,
		RootTraceId: inner.RootTraceId,
		UserAgent:   inner.UserAgent,
		Pubkey:      inner.Pubkey,
		DeviceID:    inner.DeviceID,
	}
}

// ginCtxKey is the key under which the ApiContext of this request is cached on the gin.Context.
const ginCtxKey = "mosavi.apicontext"

// NewApiContext creates (or reuses) the ApiContext of this request from the HTTP Request.
// commonapi reads the Trace-Id / Root-Trace-Id headers first and generates a new UUID when they are missing.
//
// Per-request memoization: within one request several places (the status_permission middleware + each controller) each call it once;
// without caching, commonapi would mint a new UUID on every call when the Trace-Id header is missing -> the trace is fragmented within a request and access logs
// no longer match business logs. So after the first construction it is stored in the gin.Context and the same instance, with the same trace, is reused.
//
// H2 conservative fallback: strip the embedded context from the request scope (c.Request.Context(), cancelled on return) to
// context.WithoutCancel, which keeps the old semantics that "apiCtx is never cancelled with the request", so that ctx-sensitive operations
// after a DB commit are not cancelled by a client disconnect / timeout; the values on ctx are still kept.
func NewApiContext(c *gin.Context) *ApiContext {
	if v, ok := c.Get(ginCtxKey); ok {
		if ac, ok := v.(*ApiContext); ok {
			return ac
		}
	}
	ac := wrap(commonapi.NewApiContext(c))
	ac.Context = context.WithoutCancel(ac.Context)
	c.Set(ginCtxKey, ac)
	return ac
}

// New creates a new ApiContext (Background context + a new UUID) for background tasks / non-HTTP scenarios.
func New() *ApiContext { return wrap(commonapi.New()) }

// FromContext wraps a go-common ApiContext (e.g. passed in by appnotice/debugapi) and keeps its trace; any other ctx behaves like New.
func FromContext(ctx context.Context) *ApiContext {
	if inner, ok := ctx.(*commonapi.ApiContext); ok {
		return wrap(inner)
	}
	return New()
}

// Detach creates a copy detached from the HTTP request lifecycle (context.WithoutCancel), keeping the trace.
func (ctx *ApiContext) Detach() *ApiContext { return wrap(ctx.inner.Detach()) }

// Trace creates a child ApiContext, keeping RootTraceId and generating a new TraceId.
func (ctx *ApiContext) Trace() *ApiContext { return wrap(ctx.inner.Trace()) }

func (ctx *ApiContext) GetTraceId() string                    { return ctx.TraceId }
func (ctx *ApiContext) GetRootTraceId() string                { return ctx.RootTraceId }
func (ctx *ApiContext) GetUserAgent() commonapi.UserAgentInfo { return ctx.UserAgent }
func (ctx *ApiContext) GetPubkey() string                     { return ctx.Pubkey }
func (ctx *ApiContext) GetDeviceID() string                   { return ctx.DeviceID }

// WriteTraceIdsToRequest writes TraceId / RootTraceId into the headers of an outgoing request (cross-service trace propagation).
func (ctx *ApiContext) WriteTraceIdsToRequest(r *http.Request) { ctx.inner.WriteTraceIdsToRequest(r) }

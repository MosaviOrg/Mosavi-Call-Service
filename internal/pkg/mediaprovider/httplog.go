package mediaprovider

import (
	"net/http"
	"regexp"
	"time"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/log"
)

// LoggingTransport logs one line per provider REST call: endpoint / status code / duration (observability).
//
// Only the method + the normalized path are logged: no query (the Stream api_key is in the query; although it is a public value it stays out of logs),
// no request headers (Authorization is the server token) and no body.
// When the request ctx is an *apicontext.ApiContext its trace is attached, tying the line to the request / scan round that triggered the call.
type LoggingTransport struct {
	Provider string
	Base     http.RoundTripper
}

func (t LoggingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	base := t.Base
	if base == nil {
		base = http.DefaultTransport
	}
	start := time.Now()
	resp, err := base.RoundTrip(req)
	ms := time.Since(start).Milliseconds()

	var logger *log.ContextLogger
	if ac, ok := req.Context().(*apicontext.ApiContext); ok {
		logger = log.WithTraceIds(ac.GetTraceId(), ac.GetRootTraceId())
	} else {
		logger = log.WithTraceIds("", "")
	}
	endpoint := req.Method + " " + NormalizeEndpoint(req.URL.Path)
	if err != nil {
		// The caller logs the failed operation once with the call id; this line is the transport detail.
		logger.Debugf("[Provider][%s] REST endpoint=%q failed ms=%d: %s", t.Provider, endpoint, ms, log.SafeErr(err))
		return resp, err
	}
	switch status := resp.StatusCode; {
	case status == http.StatusTooManyRequests || status >= http.StatusInternalServerError:
		// The provider is overloaded or failing: visible above INFO, aggregated (one WARN per minute).
		providerErrLog.Warnf(logger, "[Provider][%s] REST endpoint=%q status=%d ms=%d", t.Provider, endpoint, status, ms)
	case status >= http.StatusBadRequest && status != http.StatusNotFound:
		logger.Infof("[Provider][%s] REST endpoint=%q status=%d ms=%d", t.Provider, endpoint, status, ms)
	default:
		// Success, and 404 for a room that no longer exists (expected): one line per REST call, the reconciler makes
		// several every 30 s.
		logger.Debugf("[Provider][%s] REST endpoint=%q status=%d ms=%d", t.Provider, endpoint, status, ms)
	}
	return resp, nil
}

// providerErrLog aggregates the lines of provider 5xx / 429 answers.
var providerErrLog = log.NewLimiter(time.Minute)

// uuidSeg matches a UUID-shaped path segment (the callId is a UUID).
var uuidSeg = regexp.MustCompile(`/[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}`)

// NormalizeEndpoint replaces UUID segments in the path with ":id" so that the logs of one endpoint can be aggregated
// (example: /video/call/default/:id/participants).
func NormalizeEndpoint(path string) string {
	return uuidSeg.ReplaceAllString(path, "/:id")
}

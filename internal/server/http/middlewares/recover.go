package middlewares

import (
	"github.com/gin-gonic/gin"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/xerror"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/log"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/util/response"
)

// Recover turns a panic of a client-facing handler into a failure envelope (8501 INTERNAL_ERROR), ensuring that the response of /api/v1
// is always {code, msg, data}.
//
// It is attached after Encrypt: the envelope is encrypted as usual. The engine-level gin.Recovery cannot do this because it sits outside Encrypt:
// a plaintext request would get an HTTP 500 with an empty body and an encrypted request an HTTP 200 with an empty body, and the client could not parse an envelope in either case.
// The panic value and the stack are logged here; the writer of gin.CustomRecoveryWithWriter is nil so that gin does not dump the request headers.
func Recover() gin.HandlerFunc {
	return gin.CustomRecoveryWithWriter(nil, func(c *gin.Context, err any) {
		ac := apicontext.NewApiContext(c)
		log.Recovered(log.WithTraceIds(ac.GetTraceId(), ac.GetRootTraceId()), "[HTTP] handler path="+c.Request.URL.Path, err)
		response.AbortWith(c, xerror.CodeInternalError, "panic")
	})
}

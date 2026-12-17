// Package middlewares provides the HTTP middlewares.
package middlewares

import (
	"regexp"

	"github.com/gin-gonic/gin"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/xerror"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/service"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/util/response"
)

var hex64 = regexp.MustCompile(`^[0-9a-fA-F]{64}$`)

const actorKey = "callsvc.actor"

// Auth reads the authentication context (user and device are always taken from headers, the request body is not trusted).
//
// Signature verification (the Pubkey + Timestamp + Sign triple) is done uniformly by the **gateway service** and not repeated here:
// a request that reaches this point has already been authenticated by the gateway and the Pubkey in the header can be trusted. This middleware only checks the form and puts the
// identity into the request context. ⚠️ Therefore this service **must not** be exposed outside the gateway.
func Auth() gin.HandlerFunc {
	return func(c *gin.Context) {
		pubkey := c.GetHeader("Pubkey")
		device := c.GetHeader("Device-Id")
		if !hex64.MatchString(pubkey) {
			response.AbortWith(c, xerror.CodeMissingPubkey, "missing or malformed Pubkey")
			return
		}
		if device == "" {
			response.AbortWith(c, xerror.CodeInvalidParam, "missing Device-Id")
			return
		}
		c.Set(actorKey, service.Actor{Pubkey: pubkey, DeviceID: device})
		c.Next()
	}
}

// Actor takes out the authentication context (must be called after Auth).
func Actor(c *gin.Context) service.Actor {
	a, _ := c.Get(actorKey)
	return a.(service.Actor)
}

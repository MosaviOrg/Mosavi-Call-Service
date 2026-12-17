// Package router assembles the gin engine and the route groups.
// The concrete routes are registered by the RegisterXxx of each controller (see internal/controller/0module.go),
// and this package only provides the named route groups with their middlewares.
package router

import (
	"github.com/gin-gonic/gin"
	"go.uber.org/fx"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/log"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/server/http/middlewares"
)

// NewAPIV1Group is the client-facing business group: encrypted transport + authentication (signatures are verified by the gateway, only the identity is taken here).
// Full public path = the gateway prefix (if any) + this group prefix /api/v1, for example
// https://api.example.com/api/v1/calls.
//
// **Encrypt comes before Auth**: it reads the peer public key from the Pubkey header itself (the same source as Auth), so that even
// the error response of a failed authentication is encrypted. If it were attached after Auth, the client would need a separate
// plaintext parsing path for 401: once encrypted transport has an exception, the client handling must branch.
//
// Recover follows Encrypt right behind: a handler panic also returns a failure envelope (8501) and is encrypted as usual.
//
// Encryption / decryption is **attached to the client-facing group only**: the webhook group is an external delivery (the provider signs the plaintext with its own HMAC), and attaching it there
// would only make it undecryptable; the same goes for /health.
func NewAPIV1Group(r *gin.Engine, cfg config.Env) *gin.RouterGroup {
	if cfg.Basic.MosaviServiceNsec == "" {
		// It is not made a start-up failure: turning the key into a required setting would stop existing deployments from starting
		// on their next release. But it must make noise: silently not encrypting is the kind of "normal operation" that should never happen.
		log.Warnf("[Router] MosaviServiceNsec is not configured, encrypted transport is not enabled: " +
			"plaintext requests are handled as usual, requests carrying x-content-ek will be rejected (6409)")
	}
	return r.Group(cfg.Basic.PathPrefix+"/api/v1",
		middlewares.Encrypt(cfg.Basic.MosaviServiceNsec), middlewares.Recover(), middlewares.Auth())
}

// NewWebhookGroup is the provider webhook group: it bypasses the authentication middleware and is protected by each provider's HMAC verification.
// **It is not mounted under /api/v1**: it is not a client-facing contract, versioning means nothing to an external sender, and the more stable the
// URL registered with the provider the better (changing it requires re-registering the webhook). Public path = <gateway prefix>/hooks/stream.
// When basic.PathPrefix is configured the webhook and /health are also mounted under the prefix (for deployments where a load balancer forwards directly,
// and the target group health-check path is accordingly <PathPrefix>/health).
func NewWebhookGroup(r *gin.Engine, cfg config.Env) *gin.RouterGroup {
	return r.Group(cfg.Basic.PathPrefix)
}

// Module provides the engine and the two named route groups.
func Module() fx.Option {
	return fx.Module("router",
		fx.Provide(
			fx.Annotate(NewAPIV1Group, fx.ResultTags(`name:"api-v1"`)),
			fx.Annotate(NewWebhookGroup, fx.ResultTags(`name:"webhook-v1"`)),
		),
	)
}

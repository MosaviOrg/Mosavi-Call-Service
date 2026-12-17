// Package http assembles the gin engine and the global middlewares.
// The layout follows the internal/server/http/create.go of the other Mosavi HTTP services.
package http

import (
	"net/http"
	"time"

	"github.com/gin-contrib/cors"
	"github.com/gin-contrib/gzip"
	"github.com/gin-gonic/gin"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/log"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/server/http/middlewares"
)

// corsMaxAge is the cache duration of a preflight result, the same as the other Mosavi HTTP services.
const corsMaxAge = 12 * time.Hour

// Create builds the gin engine and attaches the global middlewares.
//
// # Middleware order (they affect each other and must not be reordered casually)
//
//  1. Recovery              panic safety net, must be outermost
//  2. RequestLogger         access log; before Auth/Encrypt, so authentication and decryption failures also leave a trace
//  3. CORS                  preflight and response headers
//  4. SkipGzipForEncrypt    ⚠️ must come before Gzip, see the comment of that function
//  5. Gzip                  response compression
//
// Encryption and authentication are **not here**: they are attached only to the client-facing route group (see router.NewAPIV1Group);
// /hooks/stream is an external delivery and /health is a liveness probe, and attaching them there would only break them.
//
// # Two intentional differences from the other Mosavi HTTP services
//
//  1. It uses gin.New() + Recovery, not gin.Default(). gin.Default() brings the gin Logger,
//     and adding a RequestLogger on top would produce two access log lines for one request.
//  2. It does not attach requestid. This service uses Trace-Id / Root-Trace-Id throughout (apicontext reads them from the headers,
//     logs write them as fields, and asynchronous delivery continues the chain with them). Introducing a separate request id would add one more
//     correlation key to align manually, which makes investigation slower.
func Create(cfg config.Env) *gin.Engine {
	if !cfg.Basic.IsDebug() {
		gin.SetMode(gin.ReleaseMode)
	}

	engine := gin.New()
	// gin.Recovery() would dump the request headers (Pubkey / Sign / x-content-ek ...) on a panic; log only the panic value and the stack.
	engine.Use(gin.CustomRecoveryWithWriter(nil, func(c *gin.Context, recovered any) {
		log.Recovered(nil, "[HTTP] engine path="+c.Request.URL.Path, recovered)
		c.AbortWithStatus(http.StatusInternalServerError)
	}))
	engine.Use(middlewares.RequestLogger())
	engine.Use(corsConfig())
	engine.Use(middlewares.SkipGzipForEncrypt())
	engine.Use(gzip.Gzip(gzip.DefaultCompression))
	return engine
}

// corsConfig is the cross-origin configuration.
//
// The real traffic of this service comes from iOS / Android and does not go through CORS preflight; this configuration is for a web client that may appear later,
// and also keeps the same shape as the other Mosavi HTTP services.
//
// AllowHeaders must cover all custom headers of the API contract; if one is missing a web client is blocked at preflight;
// ExposeHeaders must contain x-content-ek, otherwise browser JS cannot read it and encrypted responses cannot be decrypted.
//
// ⚠️ AllowCredentials is false, unlike the other services: they use AllowOrigins ["*"] +
// AllowCredentials true, and that combination is invalid by the CORS specification itself (browsers reject credentialed
// requests with a wildcard origin), so copying it would have no effect. Authentication in this service uses the Pubkey / Sign headers,
// not cookies, so no credentials are needed.
func corsConfig() gin.HandlerFunc {
	return cors.New(cors.Config{
		AllowOrigins: []string{"*"},
		AllowMethods: []string{"GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"},
		AllowHeaders: []string{
			"Origin", "Content-Type", "Accept",
			"Trace-Id", "Root-Trace-Id", "Pubkey", "Timestamp", "Sign", "Device-Id",
			middlewares.HeaderContentEK,
		},
		ExposeHeaders:    []string{"Content-Length", middlewares.HeaderContentEK},
		AllowCredentials: false,
		MaxAge:           corsMaxAge,
	})
}

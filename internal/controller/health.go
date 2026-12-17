package controller

import (
	"net/http"

	"github.com/gin-gonic/gin"
	"go.uber.org/fx"
)

// Health is the health-check endpoint of the load balancer target group.
//
// It is mounted in the webhook group (root path) instead of under /api/v1: the health check comes from the load balancer, not a client,
// so it must not pass the authentication middleware, nor evolve with the client-facing contract versions; changing the HealthCheckPath
// of a target group requires a load balancer configuration change, which is far more expensive than changing an API.
type Health struct {
	fx.In

	Route *gin.RouterGroup `name:"webhook-v1"`
}

func RegisterHealth(c Health) {
	c.Route.GET("/health", c.Handle)
}

// Handle only means "the process is alive and can accept requests".
//
// It deliberately does **not** probe DB / Redis / the media provider: an unhealthy target group makes the load balancer remove the instance, so a short
// downstream glitch would take the whole service out of rotation and amplify the failure. Availability of a dependency is handled at each call site
// (required settings already fail fast in config.Validate, so a running process has a complete configuration).
func (c *Health) Handle(ctx *gin.Context) {
	ctx.String(http.StatusOK, "ok")
}

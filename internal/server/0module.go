// Package server assembles the HTTP service (gin).
package server

import (
	"strings"

	"go.uber.org/fx"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/log"

	nethttp "github.com/MosaviOrg/Mosavi-Call-Service/internal/server/http"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/server/http/router"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/util/response"
)

func Module() fx.Option {
	// The engine and the global middlewares are in http.Create; the route groups are in router (they need the engine, so the latter depends on the former in order).
	return fx.Module("server",
		fx.Provide(nethttp.Create),
		// The msg of a failure envelope is rendered in the language of the requester, and every client-facing error leaves through response.
		fx.Invoke(response.UseI18n),
		fx.Invoke(logConfigGaps),
		router.Module(),
	)
}

// logConfigGaps lists the optional integrations that are not configured in one line at start-up (see config.OptionalGaps), so a degradation is visible right at deployment.
func logConfigGaps(cfg config.Env) {
	if gaps := cfg.OptionalGaps(); len(gaps) > 0 {
		log.Warnf("[Config] optional config missing: %s", strings.Join(gaps, ", "))
		return
	}
	log.Infof("[Config] optional config complete")
}

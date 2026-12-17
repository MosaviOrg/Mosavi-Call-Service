// Package infra provides the infrastructure clients: Postgres (ent), the Switchboard Redis and the i18n client.
// The media provider adapter layer is in internal/pkg/mediaprovider (wired by fxwire);
// placeholder implementations of the conversation service / downlink events / Nostr are provided inside the service module.
package infra

import (
	"go.uber.org/fx"
)

func Module() fx.Option {
	return fx.Module("infra",
		fx.Provide(
			NewCallClient,
			NewSwitchboardRedis,
			NewI18nClient,
		),
		fx.Invoke(RegisterI18nRuntime),
	)
}

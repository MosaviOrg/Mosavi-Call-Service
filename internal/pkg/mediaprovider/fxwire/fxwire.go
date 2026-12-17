// Package fxwire wires up the media provider adapter layer:
// a separate sub-package, to avoid an import cycle between mediaprovider and the concrete provider implementation.
package fxwire

import (
	"fmt"

	"go.uber.org/fx"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/mediaprovider"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/mediaprovider/stream"
)

// Module wires **one** adapter according to [media] Provider and exposes it as the mediaprovider.Adapter port;
// it also provides the webhook translator of that provider.
func Module() fx.Option {
	return fx.Module("mediaprovider",
		fx.Provide(NewProvider),
	)
}

// Provided is the output of NewProvider.
type Provided struct {
	fx.Out

	Adapter    mediaprovider.Adapter
	Translator mediaprovider.WebhookTranslator
}

// NewProvider is the fx constructor entry.
func NewProvider(cfg config.Env) (Provided, error) {
	switch p := cfg.Media.ProviderName(); p {
	case mediaprovider.ProviderStream:
		a, err := stream.NewStream(cfg)
		if err != nil {
			return Provided{}, err
		}
		return Provided{Adapter: a, Translator: stream.NewWebhookTranslator(stream.Config{
			APISecret: cfg.Stream.APISecret, CallType: cfg.Stream.CallType,
		})}, nil
	default:
		return Provided{}, fmt.Errorf("media provider %q unsupported", p)
	}
}

package fxwire

import (
	"testing"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/mediaprovider"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/mediaprovider/stream"
)

// The Stream adapter is wired and the webhook translator is provided with it; an empty Provider wires Stream as well.
// Construction makes no outbound call, so no fake server is needed.
func TestNewProviderSelectsOne(t *testing.T) {
	for _, provider := range []string{"stream", ""} {
		var cfg config.Env
		cfg.Media.Provider = provider
		cfg.Stream = config.Stream{APIKey: "k", APISecret: "s", CallType: "my_call", SystemUserID: "sys"}
		out, err := NewProvider(cfg)
		if err != nil {
			t.Fatalf("provider %q: %v", provider, err)
		}
		if _, ok := out.Adapter.(*stream.Stream); !ok {
			t.Fatalf("provider %q: adapter = %T", provider, out.Adapter)
		}
		if out.Translator == nil || out.Translator.Provider() != mediaprovider.ProviderStream {
			t.Fatalf("provider %q: translator = %v", provider, out.Translator)
		}
	}
}

func TestNewProviderFailFast(t *testing.T) {
	var cfg config.Env
	cfg.Media.Provider = "stream" // key missing
	if _, err := NewProvider(cfg); err == nil {
		t.Fatal("stream without keys must fail")
	}
	cfg.Media.Provider = "steam"
	if _, err := NewProvider(cfg); err == nil {
		t.Fatal("unknown provider must fail")
	}
}

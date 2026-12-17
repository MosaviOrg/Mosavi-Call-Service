package app

import (
	"os"
	"testing"

	"go.uber.org/fx"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/controller"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/cron"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/infra"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/mediaprovider/fxwire"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/repo"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/server"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/service"
)

// TestModuleGraph checks that the fx dependency graph is complete (constructors are not executed, no database connection).
func TestModuleGraph(t *testing.T) {
	os.Setenv("CALLSVC_TEST_DB_HOST", "127.0.0.1") // allow env.toml to be missing
	if err := fx.ValidateApp(
		fx.Supply(config.NewEnv()),
		infra.Module(), fxwire.Module(), repo.Module(),
		service.Module(), controller.Module(), server.Module(), cron.Module(),
	); err != nil {
		t.Fatalf("fx graph invalid: %v", err)
	}
}

// DB client: CallClient wraps the ent client together with
// the native *sql.DB and runs the ent auto-migration on construction (fail-fast);
// the DSN is assembled from the structured [sql] configuration, and the logical database selects the schema through search_path.
package infra

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"

	"entgo.io/ent/dialect"
	entsql "entgo.io/ent/dialect/sql"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/ent_call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/log"

	"github.com/lib/pq"
)

type CallClient struct {
	*ent_call.Client
	Db *sql.DB
}

func NewCallClient(cfg config.Env) (*CallClient, error) {
	client, db, err := GenCallClient(cfg, cfg.Sql.Schema)
	if err != nil {
		return nil, err
	}
	return &CallClient{Client: client, Db: db}, nil
}

func GenCallClient(cfg config.Env, schema string) (*ent_call.Client, *sql.DB, error) {
	dsn := buildDSN(cfg, schema)
	// The errors of this function reach the start-up log (fx): their driver text is sanitised (log.SafeErr keeps the
	// SQLSTATE of a server error and drops URLs, credentials and addresses).
	sqlDB, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, nil, errors.New("failed opening connection to postgres: " + log.SafeErr(err))
	}
	sqlDB.SetMaxOpenConns(100)
	sqlDB.SetMaxIdleConns(50)
	sqlDB.SetConnMaxLifetime(5 * time.Minute)
	sqlDB.SetConnMaxIdleTime(30 * time.Minute)

	// The ent auto-migration only creates tables, not the schema itself: when search_path points at a schema that does not exist
	// it reports "current_schema() defined in search_path was not found", which is hard to tell apart from
	// a configuration mistake. The schema is therefore created here idempotently, so nobody has to run CREATE SCHEMA by hand
	// for every new environment.
	if err := ensureSchema(sqlDB, schema); err != nil {
		_ = sqlDB.Close()
		return nil, nil, err
	}

	entDrv := entsql.OpenDB(dialect.Postgres, sqlDB)
	client := ent_call.NewClient(ent_call.Driver(entDrv))
	// The auto-migration creates the schema including the partial unique indexes and CHECK constraints.
	if err := client.Schema.Create(context.Background()); err != nil {
		_ = sqlDB.Close()
		return nil, nil, errors.New("failed creating call schema: " + log.SafeErr(err))
	}
	return client, sqlDB, nil
}

// ensureSchema idempotently creates the schema named by search_path. An empty schema means the default public.
// The identifier is escaped with pq.QuoteIdentifier: it comes from configuration rather than user input, but building DDL without escaping
// is a hole that should not be opened.
func ensureSchema(db *sql.DB, schema string) error {
	if strings.TrimSpace(schema) == "" {
		return nil
	}
	stmt := "CREATE SCHEMA IF NOT EXISTS " + pq.QuoteIdentifier(schema)
	if _, err := db.ExecContext(context.Background(), stmt); err != nil {
		return fmt.Errorf("failed ensuring schema %q: %s", schema, log.SafeErr(err))
	}
	return nil
}

// buildDSN builds the connection URL. Every part is escaped (url.UserPassword, url.Values), so a user name or password
// with reserved characters (@ / ? % : # and so on) reaches the server unchanged and never makes the URL unparsable
// (net/url would quote the whole URL, password included, in its parse error). lib/pq decodes the URL (pq.ParseURL).
func buildDSN(cfg config.Env, schema string) string {
	envSql := cfg.Sql
	q := url.Values{}
	if envSql.SSLMode != "" {
		q.Set("sslmode", envSql.SSLMode)
	}
	if envSql.Timezone != "" {
		q.Set("timezone", envSql.Timezone)
	}
	if schema != "" {
		q.Set("search_path", schema)
	}
	u := url.URL{
		Scheme:   "postgres",
		User:     url.UserPassword(envSql.User, envSql.Password),
		Host:     net.JoinHostPort(envSql.Host, strconv.FormatUint(uint64(envSql.Port), 10)),
		Path:     "/" + envSql.Database,
		RawQuery: q.Encode(),
	}
	return u.String()
}

// Allows native SQL queries (the only raw SQL exit; inside transactions always use the ent API).
func (cc *CallClient) QueryContext(ctx context.Context, query string, args ...interface{}) (*sql.Rows, error) {
	return cc.Db.QueryContext(ctx, query, args...)
}

func (cc *CallClient) ExecContext(ctx context.Context, query string, args ...interface{}) (sql.Result, error) {
	return cc.Db.ExecContext(ctx, query, args...)
}

func (cc *CallClient) BeginTransaction(ctx context.Context) (*ent_call.Tx, error) {
	tx, err := cc.Client.Tx(ctx)
	if err != nil {
		return nil, err
	}
	return tx, nil
}

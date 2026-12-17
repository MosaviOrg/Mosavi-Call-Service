package infra

import (
	"context"
	"crypto/tls"
	"fmt"
	stdlog "log"
	"strconv"
	"strings"
	"time"

	"github.com/go-redis/redis"
	redisv9 "github.com/redis/go-redis/v9"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/log"
)

func init() {
	// go-redis v9 writes its own lines (pool dial failures and so on) to stderr with the server address; send them
	// through the service logger instead, scrubbed and at most one WARN per minute.
	redisv9.SetLogger(redisLogger{})
	// go-redis v6 takes a standard library logger: its lines are forwarded the same way.
	redis.SetLogger(stdlog.New(redisV6Writer{}, "", 0))
}

// redisV6Writer receives the lines of the go-redis v6 logger.
type redisV6Writer struct{}

func (redisV6Writer) Write(p []byte) (int, error) {
	redisLog.Warnf(nil, "[Redis] %s", log.Scrub(strings.TrimSpace(string(p))))
	return len(p), nil
}

// redisLog limits the WARN lines of go-redis to one per minute (the others at DEBUG).
var redisLog = log.NewLimiter(time.Minute)

// redisLogger adapts go-redis' internal logger to the service logger.
type redisLogger struct{}

func (redisLogger) Printf(_ context.Context, format string, v ...interface{}) {
	redisLog.Warnf(nil, "[Redis] %s", log.Scrub(fmt.Sprintf(format, v...)))
}

// SwitchboardRedis connects to the Redis database of Switchboard (RedisConfig.SwitchboardDB). Client reads the connection keys
// Switchboard writes when a client connects (switchboard:pubkey:<pubkey>, switchboard:conn:<pubkey>:<deviceID>) and keeps this
// service's own VoIP marks; this service never writes the Switchboard keys.
type SwitchboardRedis struct {
	Client *redis.Client
	// The Stream client connects to the same database, for the ws-gateway shard streams (go-common pushstream) and the presence
	// stream (go-common svcstream); go-common only supports go-redis v9.
	Stream *redisv9.Client
}

func NewSwitchboardRedis(config config.Env) *SwitchboardRedis {
	envRedis := config.RedisConfig

	options := &redis.Options{
		Addr:     envRedis.Host + ":" + strconv.Itoa(envRedis.Port),
		Password: envRedis.Password,
		DB:       envRedis.SwitchboardDB,
	}

	if envRedis.TLS {
		options.TLSConfig = &tls.Config{
			MinVersion: tls.VersionTLS12,
		}
	}

	return &SwitchboardRedis{
		Client: redis.NewClient(options),
		Stream: redisv9.NewClient(&redisv9.Options{
			Addr: options.Addr, Password: options.Password, DB: options.DB, TLSConfig: options.TLSConfig,
		}),
	}
}

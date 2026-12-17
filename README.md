# Mosavi-Call-Service

The signalling service for voice and video calls (1v1 and group) of the Mosavi messaging app. It owns the call
state machine, issues the credentials with which clients join a call, and delivers call events to clients.
Media itself is carried by the third-party platform [Stream](https://getstream.io) (Video); this service never relays media.

## Where it sits

- Clients reach the HTTP API through the Mosavi gateway. The gateway verifies the request signature and passes the
  caller's public key in the `Pubkey` header (plus a `Device-Id` header). This service trusts those headers and
  does not verify signatures itself, so it **must not** be exposed outside the gateway.
- Call events go down to clients through other Mosavi services: online devices through the ws-gateway (WebSocket; the
  service writes the events to the gateway's Redis shard streams), offline devices through the push service (APNs VoIP / FCM).
  Group membership and burn-after-reading settings come from
  [Mosavi-Api-Service](https://github.com/MosaviOrg/Mosavi-Api-Service) (the `[moss]` settings). Call records are
  published to Nostr relays.
- Stream calls the service back with webhooks (`POST /hooks/stream`) to report participants joining and leaving.

### Network exposure

`basic.httpAddress` defaults to `127.0.0.1:8080` (loopback only) when it is empty, and the sample config uses the same
value. This works when the Mosavi gateway runs on the same host.

If you set any other address (`:8080`, `0.0.0.0:8080`, a private IP, or inside a container, where loopback is not
reachable from other containers), you **must** isolate the port at the network level: a firewall / security group or a
private network that only the Mosavi gateway can reach. Never publish the port to the internet.

## Requirements

| What | Needed for |
| - | - |
| Go (version in `go.mod`) | build |
| PostgreSQL | all call state (the schema is created automatically, see Database) |
| Redis (shared with Switchboard and the ws-gateway) | Switchboard connection lookups, presence, push streams, push bookkeeping |
| A Stream account | an app with an API key, an API secret and a call type (see below) |
| Mosavi-Api-Service | group membership checks and burn-after-reading settings (`[moss]`; membership can be replaced by a stub for integration testing: `call.stubAllowAllMembership`) |
| A push service | offline wake-up (optional and not open source: without `moss.pushServiceBaseUrl` no offline push is sent) |
| A Nostr relay | call records (required when `basic.env = "release"`) |

On the Stream side you need:

- the API key and API secret of a Stream Video app;
- a call type (its name goes into `stream.callType`). The service signs call tokens that are limited to one call with
  `call_cids`, and the code relies on the call type's permissions to let the `user` role enter only calls named in
  the token and to refuse entering ended calls; these permissions are configured in the Stream dashboard;
- a webhook that points at `POST /hooks/stream` of this service and is subscribed to
  `call.session_participant_joined`, `call.session_participant_left` and `call.session_ended`.

## Configuration

Copy [`env.example.toml`](env.example.toml) to `env.toml` in the working directory and replace the placeholders.
`env.toml` is loaded at start-up; if the `ENV_CONTENTS` environment variable holds the same configuration as JSON, it
is used instead. Secrets can also be set with `CALLSVC_*` environment variables (for example
`CALLSVC_STREAM_APISECRET` or `CALLSVC_SQL_PASSWORD`). Required settings are validated at start-up and a missing one
stops the service. The sample uses `basic.env = "release"`, which also requires the `[nostr]` settings; use `debug` or
`local` only for development (`debug` also registers the debug endpoint, `local` does not).
`call.stubAllowAllMembership` is accepted only with `basic.env = "debug"` or `"local"`; with any other value the service
refuses to start. A working local setup of this service together with the other Mosavi services (key pairs, `[moss]`,
`[nostr]`, Redis database) is in
[docs/SELF_HOSTING.md](https://github.com/MosaviOrg/Mosavi-Gateway-Service/blob/main/docs/SELF_HOSTING.md) of
Mosavi-Gateway-Service. The sample has one comment per key; the authoritative description of every key is the comment on
the struct fields in [`internal/config/config.go`](internal/config/config.go).

Logging: JSON lines on stderr (`ts`, `level`, `caller`, `msg`, plus `trace.id` / `root.trace.id` / `callId` where
known). The level is `basic.logLevel` (`debug`, `info`, `warn`, `error`; default `info`), overridden by
`CALLSVC_BASIC_LOGLEVEL` or, when that is not set, by `LOG_LEVEL`. At `info` the service writes start-up / shutdown lines, call lifecycle events, refusals of
call operations and every server-side failure (ERROR, once, with the call id); per-request access lines, provider REST
calls, webhook receipts and client mistakes are written at `debug`. Public keys are shortened, and keys, tokens,
credentials, request bodies and client IP addresses are never logged.

## Database

There are no migration files. At start-up the service creates the configured PostgreSQL schema (`sql.schema`) if it is
missing and runs the ent auto-migration, which creates and updates the tables, partial unique indexes and CHECK
constraints. The data model is defined in [`internal/ent_call/schema`](internal/ent_call/schema); the generated code
is refreshed with `go generate ./internal/ent_call` (ent with the `sql/upsert` and `sql/lock` features).

## Build and run locally

```bash
go build ./...
cp env.example.toml env.toml     # then edit the placeholders
go run .                         # listens on basic.httpAddress
curl http://127.0.0.1:8080/health
```

Tests:

```bash
go test ./...
```

The tests in `internal/service` start a temporary PostgreSQL and need `initdb` and `pg_ctl` on the `PATH` (or set
`CALLSVC_TEST_DB_HOST`, `CALLSVC_TEST_DB_PORT`, `CALLSVC_TEST_DB_USER`, `CALLSVC_TEST_DB_PASSWORD`,
`CALLSVC_TEST_DB_DATABASE` and `CALLSVC_TEST_DB_SCHEMA` to use an existing database).

## HTTP API

Client-facing routes live under `/api/v1` (and under `basic.pathPrefix` if one is configured). The HTTP status is
always 200; the result is in the `code` of the `{code, msg, data}` envelope. The full definition is in
[docs/api.yaml](docs/api.yaml). Request bodies are limited to 1 MiB of JSON, and an encrypted body (`x-content-ek`) to
2 MiB of ciphertext; a larger encrypted body is refused with `8400` before it is read.

| Route | Purpose |
| - | - |
| `POST /api/v1/calls` | create a 1v1 or group call |
| `POST /api/v1/calls/{callId}/accept` | accept a call or join a group call; returns the credentials |
| `POST /api/v1/calls/{callId}/end` | end, decline or leave |
| `POST /api/v1/calls/{callId}/invite` | invite group members during a call |
| `POST /api/v1/calls/{callId}/joined-hint` | tell the server the client joined the room (triggers early verification) |
| `POST /api/v1/calls/{callId}/ring-status` | the callee device reports whether the incoming call alerted the user (for example filtered by do-not-disturb); recorded only |
| `GET /api/v1/calls/active` | snapshot of the caller's active calls |
| `POST /api/v1/debug/notice` | debug endpoint, registered only when `basic.env = "debug"` (a warning is logged at start-up); its conversation notification goes only to the caller's own devices, a `targetPubkey` naming anyone else is not delivered |
| `POST /hooks/stream` | Stream webhook (not a client contract; verified with the Stream signature) |
| `GET /health` | liveness check |

## Layout

`main.go` -> `cmd/server` -> `internal/app` (fx wiring). Modules: `config`, `infra` (PostgreSQL, Redis, i18n
clients), `ent_call` (ent schema and generated code), `repo` (one repository per table), `pkg/mediaprovider` (media
provider port, the Stream implementation, fx wiring), `service` (state machine and orchestration, explicit
transactions), `controller` and `server/http` (routes and middlewares), `cron` (deadline scan, reconciliation and
task workers), `model` (domain types, response codes) and `util` (response envelope, request parsing).

## Documentation

- [docs/architecture.md](docs/architecture.md): components, state machine, reliability and security
- [docs/api.yaml](docs/api.yaml): OpenAPI definition of the HTTP API
- [docs/response-codes.md](docs/response-codes.md): business response codes
- [docs/push-events.md](docs/push-events.md): downlink events, push payloads and Nostr call records

## Trademarks

"Mosavi" and the Mosavi logo are trademarks and are not licensed under the AGPL. If you distribute a
modified version or run it as a public service, use your own name and logo so that it cannot be confused with the
official Mosavi service.

## License

Copyright (C) 2026 Mosavi

Mosavi-Call-Service is licensed under the [GNU Affero General Public License v3.0](LICENSE).

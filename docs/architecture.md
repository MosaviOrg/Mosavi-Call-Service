# Architecture

The architecture of the Mosavi call service: components, channels, the state machine, the data model, reliability and security.
Diagrams use Mermaid.

---

## 1. Scope

The service carries the **1v1 calls** and **group calls** (audio / video) of Mosavi. Key choices:

| Aspect | Choice |
| - | - |
| Business commands (uplink) | **all over HTTP**; idempotency is derived by the server from business facts and the client sends no key; WebSocket is downlink only |
| State storage | **PostgreSQL**: unique constraints, row locks and conditional updates are the foundation of correctness |
| Room access control | a private Stream call + a call token signed locally by the server, limited to one call and bound to the caller's pubkey |
| Source of media facts | **Stream webhook (primary) + joined-hint (acceleration) + presence final judgement (fallback)** |
| Timeouts | **persisted deadlines + a 5s scan task** (nothing is lost on a process restart) |

Out of scope: the media transport itself is carried by Stream (SFU); group membership, block lists and so on are provided authoritatively by Mosavi-Api-Service (configured in `[moss]`) and are not copied here.

## 2. Overview

```mermaid
flowchart LR
    subgraph Client["Client (per device)"]
        APP["Call app layer<br/>(UI / CallKit / Telecom)"]
        SDK["Stream Video SDK<br/>(join / media / callbacks)"]
    end

    subgraph CallSvc["Call service"]
        API["Call API (HTTP)<br/>state machine + credentials + rate limits"]
        HK["Webhook receiver<br/>signature check + short transaction"]
        EV["Event delivery adapter<br/>(downlink routing)"]
        SCAN["Deadline scan worker (5s)<br/>+ 30s presence reconciliation"]
        JOB["Task worker<br/>(room deletion / Nostr publishing)"]
    end

    PG[("PostgreSQL<br/>calls / slots / sessions / invitations<br/>webhook dedup / task tables")]

    subgraph Push["Downlink channels"]
        SB["WebSocket downlink<br/>(ws-gateway shard streams;<br/>Switchboard holder for direct clients)"]
        VOIP["Push service: VoIP push<br/>(iOS PushKit -> CallKit)"]
        FCM["FCM high priority<br/>(Android)"]
    end

    subgraph Stream["Stream"]
        SR["Stream REST<br/>create / end call, query participants, kick"]
        SFU["Stream call (SFU)"]
    end

    CONV["Conversation APIs ([moss] settings,<br/>Mosavi-Api-Service)<br/>membership / group gen pubkey"]
    NR["Nostr relay<br/>call record events"]

    APP -->|"HTTP business commands"| API
    APP --- SDK
    SDK <-->|WebRTC| SFU
    API --> SR
    SFU -->|"session participant joined/left<br/>session ended"| HK
    API <--> PG
    HK <--> PG
    SCAN <--> PG
    JOB <--> PG
    SCAN --> SR
    JOB --> SR
    EV --> SB --> APP
    EV --> VOIP --> APP
    EV --> FCM --> APP
    API --> EV
    HK --> EV
    SCAN --> EV
    API <--> CONV
    JOB --> NR
```

Points:

- **The call API is the only entry point of business commands.** The webhook receiver, the scan worker and the task worker share the same PostgreSQL conditional-update logic with the API, and any of them can advance a call to the correct state.
- **Event delivery is a pure downlink adapter**: online devices go through the WebSocket downlink (events are written to the ws-gateway shard streams with category `callsvc`; Switchboard delivers them to direct clients; no uplink commands) and offline devices go through the push service (VoIP push on iOS, FCM high priority on Android).
- Stream does media and media facts only: creating a call, ending a call, querying participants and kicking go through Stream REST, and joining / leaving / session ending arrive by webhook. **Credential issuing is not among them**: the server signs call tokens locally (see 4.4).
- **Every interaction with Stream goes through the port/adapter layer**, and the domain layer knows no provider concept (see 4).

## 3. Channels and responsibilities

| Channel | Protocol | Direction | Responsibility | Consequence of failure |
| - | - | - | - | - |
| Call API | HTTPS | uplink | all business intents (create / accept / end / join / invite / hint); HTTP is always 200 and the business result is in `code` | business commands unavailable (a core dependency) |
| WebSocket downlink (ws-gateway shard streams; Switchboard holder for direct clients) | Redis stream -> WSS | downlink | downlink events (incoming call / stop ringing / group banner and so on) | covered by push and foreground compensation |
| Push service (VoIP / FCM) | push | downlink | offline wake-up and bringing up the incoming call | covered by the local stop-ringing timer and the snapshot |
| Stream SDK | WebRTC | both | joining, media, network recovery | the SDK deciding it cannot recover ends the call |
| Stream webhook | HTTPS | inbound | authoritative media facts (join / leave / session end) | covered by joined-hint and the presence final judgement |
| Stream REST | HTTPS | outbound | create / end call, query participants, kick | only creating new calls is unavailable; accepting, joining and existing calls are unaffected |

**Design invariants**: credentials are sent only in authenticated HTTP responses; the long connection is downlink only; business intents and room facts each own one thing; idempotency and uniqueness rest on PostgreSQL rather than caches;
the business state machine lives only on the server; the eligibility for idempotency and resends is bound to persisted identity facts (`accepted_device_id` / `caller_device_id`) and the client holds no idempotency key.

## 4. Ports and adapters: the domain does not know Stream

All dependencies of the call service on the media provider (creating a room, issuing credentials, presence, kicking, deleting a room, webhook) go **through ports**, and the domain layer imports no provider SDK or HTTP client.
The code is in `internal/pkg/mediaprovider` (the ports and provider-independent types) and `internal/pkg/mediaprovider/stream` (the Stream implementation).

### 4.1 Why this layer

1. **Testability (the biggest benefit).** The correctness of the service lies almost entirely in state transitions and races: mutual dial arbitration, the accept CAS, the two webhook orders of session replacement, convergence of three channels, re-fetching after a crash.
   With a port these branches can be built **deterministically** in unit tests with a fake provider, including orders that are hard to reproduce in a real environment: "the webhook arrives before the hint", "a presence query fails", "a late joined of the same session".
2. **Provider risk isolation.** When rate limits, price changes or regional outages hit, the replacement surface is one package rather than the whole service layer.

### 4.2 Outbound port

The interface is defined by **the actions the domain needs**, not by the provider API surface:

```go
// internal/pkg/mediaprovider
type Adapter interface {
    CreateRoom(ctx, spec RoomSpec) (RoomRef, error)       // the returned RoomRef carries the URL given by the provider
    LookupRoom(ctx, name string) (RoomRef, error)         // creation convergence path only: the room-creation response was lost but the room exists
    IssueCredential(ctx, room RoomRef, userID string, ttl time.Duration) (Credential, error) // signs locally, no outbound call
    Snapshot(ctx, room RoomRef) (Presence, error)         // the only fact entry of final judgement and reconciliation
    DeleteRoom(ctx, room RoomRef) error
    Eject(ctx, room RoomRef, session SessionID) error
}
```

Optional ports: `CredentialTTLPolicy` (an implementation whose credential validity does not follow the domain default) and `Provisioner` (pre-registering participants with the provider; Stream pre-registers users).

Design points:

- `Presence.RoomExists = false` abstracts "the call no longer exists" into a domain concept, so the `room_unavailable` terminal state needs to know no HTTP status code.
- `Presence.TakenAt` lets "only a snapshot that was started after the deadline expired and returned successfully counts as fresh" be checked in the domain layer rather than relying on every call site.
- There are **no** unused actions such as `UpdateRoom` / `ListRooms`: the interface grows on demand and is not laid out in advance.
- `RoomRef.URL` takes the value the provider gives instead of being assembled from a configured domain name: assembling would require one more base URL, and a wrong value shows up as clients being unable to connect without the server noticing. The cost is that when the room-creation response is lost
  (timeout / crash) the row has no `room_url` and `LookupRoom` must ask once; that is the only reason `LookupRoom` exists. Stream has no URL concept, so the adapter uses the derivable placeholder `stream://<callType>/<callId>`, only to satisfy the criterion "room_url non-empty = room ready" and the client contract.

### 4.3 Inbound port: fact translation

The provider JSON of a webhook must not enter the domain layer.

```go
type Fact struct {
    Kind            FactKind  // participant_joined | participant_left | session_ended
    Room            RoomRef
    UserID          string    // = pubkey
    Session         SessionID
    OccurredAt      time.Time // media fact time, not the delivery time
    ProviderEventID string    // deduplication key
    Reason          string    // leave reason given by the provider, logs only
}
```

| Concern | Owner | Reason |
| - | - | - |
| HMAC signature verification, gzip handling | adapter | provider protocol details |
| field name mapping of the payload | adapter | provider schema |
| HTTP 200 / 503 answer semantics | adapter | provider redelivery protocol (200 = handled or permanently unprocessable, 503 = temporary failure, please redeliver) |
| **deduplication by `ProviderEventID`** | **domain layer** | "an event takes effect exactly once" is a domain invariant, and the dedup record must be committed in the same transaction as the business update |
| conditional updates and state transitions | domain layer | n/a |

### 4.4 Credentials: signed locally

`IssueCredential` always **signs locally**: a Stream call token is an HS256 JWT signed with the Stream API secret, with the user id (the pubkey) and a `call_cids` claim listing exactly the one call. It is a local HMAC computation and makes **no outbound call**, so credential
issuing has no transient failure of its own and there is no "credential issuing retryable" response code. The outbound calls per touch point:

| Touch point | Outbound calls | Note |
| - | - | - |
| `POST /calls` | **1** (create the call) | the only client path that still waits for Stream (users are pre-registered concurrently and a failure there only logs) |
| `POST /accept` | **0** | accepting does not depend on Stream availability at all |
| `POST /accept` (group join) | **0** | many members joining concurrently produce no load on Stream |
| re-fetching credentials after a crash | **0** | purely local |

Key properties (see `internal/pkg/mediaprovider/stream`):

- **Validity**: the token is signed up to the room lifetime (the product maximum, 1v1 2h / group 4h) and not for the domain default of 60s: the client SDK keeps the signalling WebSocket with it and presents it again on every reconnect, and a 60s token would turn a short network glitch into a dropped call.
  When the room lifetime is unknown or already passed it falls back to the default.
- **Revocation does not rely on expiry**: `call_cids` limits the token to this one call; on a terminal state the room deletion task ends the call and the call type does not grant joining ended calls; unauthorized / late connections are revoked person by person with Eject
  (`KickUser` with `block: true`), after which the same token cannot re-enter. The admission constraint itself (the `user` role may join only calls named in the token, and ended calls cannot be joined) lives in the grants of the call type in the Stream dashboard and **cannot be enforced by code**.
- **Per member, never shared**: a credential is issued per member and per call; sharing one would break the binding between identity and session, per-member revocation, and the attribution of webhooks and presence.
- **Secret handling**: the API secret doubles as the signing key and the webhook HMAC key. It must not appear in logs or error messages, and neither must the token itself. The `apiKey` is a public value and is sent to clients in `mediaConfig`.
- **Fail-fast at start-up**: `apiKey`, `apiSecret`, `callType` and `systemUserID` are all required; a missing one fails start-up, because otherwise it only shows up as clients being refused or every webhook failing verification.

The credential response carries `roomUrl` (the placeholder above), `token`, `mediaProvider` (`stream`) and `mediaConfig` (`{apiKey, callType, callId}`, public values only).

### 4.5 Stream specifics

- **Create**: `GetOrCreate` call (idempotent by call id, so no 409 lookup is needed); `ring` and `notify` are explicitly off (incoming-call notification is the job of Switchboard / push, and a second push from Stream would ring twice); `created_by_id` is the system user;
  the maximum duration is set through `max_duration_seconds` (counted from the session start, not an absolute expiry, so the absolute deadline is enforced by the server deadline scan + room deletion).
- **Unique connection per identity**: Stream has no `enforce_unique_user_ids`; a single connection relies on a cooperative client leave plus a server-side Eject as a fallback. `Eject` kicks **by user** (`KickUser`, with block) because there is no kick by session.
- **Presence snapshot**: `GetCall` gives the candidate user ids from `call.session.participants`, and `QueryCallParticipants` with a `user_id $in` filter then gives the currently connected connections (the endpoint requires a non-empty filter). Snapshot identities may be truncated by the provider, so presence matches by session id (exact) or by
  an identity prefix of at least 32 characters.
- **Ending a call**: `End` (Delete alone does not disconnect people in the room); a missing or already ended call counts as success.
- **Webhook**: `X-Signature` = hex(HMAC-SHA256(API secret, raw body)), the body may be gzip-compressed (the signature covers the decompressed body; a body that decompresses to more than 1 MiB is rejected before verification), there is **no timestamp** so replay protection can only rely on deduplication by `X-Webhook-Id`; the retry budget is small (at most 5 attempts / 15s per event), so a 503 cannot recover from a long
  outage and terminal states still depend on snapshot reconciliation. Subscribed events: `call.session_participant_joined`, `call.session_participant_left`, `call.session_ended`; other event types and other call types are ignored.

### 4.6 Deliberately not done

| Proposal | Why not |
| - | - |
| asynchronous room creation (queue + polling or push) | the client must have the credentials to join the room, and making the most sensitive dialling path asynchronous adds a hop; **the right answer is that local signing removes calls, not that they become asynchronous** |
| webhook -> "enqueue + worker applies" | it loses the natural back-pressure of provider redelivery (503 means redeliver) and requires building retries and ordering; the current short transaction (dedup + row lock + conditional update) is small enough |
| split the adapter into a separate microservice | one more hop of latency and one more failure domain, while package-level isolation already gets almost all the benefit |
| a pool of pre-created rooms | breaks the invariant `room_name = callId`, on which "deleting the room revokes all credentials", "looking up the room by callId to converge" and "locating the call from a webhook with zero extra queries" all rest |
| designing a generic interface for "any SFU" | over-abstraction: the interface is defined by the actions already used, and capability grows when a provider is really replaced |

## 5. Server state machines

### 5.1 1v1

```mermaid
stateDiagram-v2
    [*] --> CREATING : POST /calls (takes both active slots)
    CREATING --> CALLER_JOINING : room created + caller credentials signed
    CREATING --> FAILED : room creation confirmed failed / creation convergence timeout
    CALLER_JOINING --> RINGING : caller join confirmed (webhook / hint / final judgement)
    CALLER_JOINING --> CANCELED : /end (caller)
    CALLER_JOINING --> FAILED : 20s final judgement, not in the room
    RINGING --> ANSWERED : /accept (CAS, first device)
    RINGING --> REJECTED : /end (callee)
    RINGING --> CANCELED : /end (caller)
    RINGING --> MISSED : 45s ring timeout
    RINGING --> FAILED : caller left, final judgement
    ANSWERED --> CONNECTED : both in the room, confirmed
    ANSWERED --> ENDED : /end
    ANSWERED --> FAILED : 20s join final judgement failed
    CONNECTED --> ENDED : /end / leave final judgement / room expired
    REJECTED --> [*]
    CANCELED --> [*]
    MISSED --> [*]
    FAILED --> [*]
    ENDED --> [*]
```

- Key design: **the caller joins the room and holds the place first, then the callee rings**, so the callee does not join an empty room after accepting.
- `ANSWERED` and `CONNECTED` are separate: the former is the business commitment of having obtained a token, the latter is a media fact. In `ANSWERED` the `accepted_device_id` device resending within the join deadline can get credentials again (this covers only a lost response; **a crash after accepting is handled as the call being over, with no re-entry**).
- Reconnection after a network drop is entirely left to the SDK; when the SDK decides it cannot recover the client calls `/end` immediately, and the server has no business reconnect state.
- Other terminal reasons (for example `busy`, `caller_left`, `provider_unavailable`, `room_expired`) are described in the API definition and in `internal/model/call`.

### 5.2 Group (meeting room model)

```mermaid
stateDiagram-v2
    [*] --> CREATING : POST /calls (group_id unique slot)
    CREATING --> ACTIVE : first member join confirmed (initial invitations and banner sent)
    CREATING --> FAILED : room creation failed / nobody joined
    ACTIVE --> EMPTY_GRACE : in the room <= 1 and no valid invitation (60s grace)
    EMPTY_GRACE --> ACTIVE : someone joins / a new invitation within the grace period
    EMPTY_GRACE --> ENDED : still empty after 60s / drops to zero during the grace period
    ACTIVE --> ENDED : room expired / room does not exist / nobody joined in time
    FAILED --> [*]
    ENDED --> [*]
```

- A group has no RINGING / ANSWERED / CONNECTED: accepting and declining are **per member** (an invitation record + `invite_deadline_at`), and the room state machine only manages the lifecycle.
- Uniqueness is guaranteed by the partial unique index `UNIQUE(group_id) WHERE state IN (CREATING, ACTIVE, EMPTY_GRACE)` (PostgreSQL).
- There is **no initiator privilege** after activation: the initiator hanging up is equivalent to any other member leaving; the only whole-call actions of the initiator are cancelling during `CREATING` and leaving before the first invitee joined the room.

## 6. Convergence of media facts: three channels, one conditional update

All key state advances (join confirmation, leave final judgement, empty-room final judgement) converge on **the same PostgreSQL conditional update**; of three independent fact channels whoever arrives first takes effect, and a latecomer automatically becomes a no-op because the state condition is not met:

```mermaid
flowchart TD
    W["Stream webhook<br/>(normal, event driven)"] --> CU
    H["joined-hint + presence<br/>(client-triggered acceleration, sub-second)"] --> CU
    D["deadline scan + presence final judgement<br/>(last fallback, 5s period)"] --> CU
    CU["Conditional update (state + deadline + state_version as conditions)<br/>downlink events are sent after the commit"] --> PG[("PostgreSQL call row")]
```

- **webhook**: in one short transaction it does deduplication by event id, call row locking and state / member / deadline updates; HTTP 200 is returned only after a successful commit, and a temporary failure returns 503 so that Stream redelivers.
  A permanent data error (for example a class 22/23 database error) is not retried: it is answered with 200 and an error-level log.
- **joined-hint**: after the joined callback of the client SDK it calls `POST /calls/{id}/joined-hint`, and the server immediately does one fresh presence verification; a hint is not a fact but a trigger for early verification, so the moment the callee starts ringing is not held hostage by the webhook delivery latency.
  On Stream the verification is delayed by default (the webhook usually arrives about 0.3s after the callback) and queries the snapshot only if the call has still not advanced by then.
- **deadline scan**: the deadlines `creating / first_join / ring / join / leave_confirm / grace / room_exp` are all persisted on the call row, scanned every 5s and taken over through conditional updates, so a process restart loses nothing; an expiry of a join / leave / empty-room deadline only triggers the presence final judgement,
  and only a **fresh snapshot** can advance the terminal state. A failed snapshot does not push the deadline back; once the give-up window after the original deadline is exceeded the call falls back to `provider_unavailable`. The scan and the 30s reconciliation are two independent loops, each processing calls with bounded concurrency;
  on shutdown these background loops are stopped first and then HTTP is drained.

## 7. Data model (logical)

Storage is a single PostgreSQL database (schema in `internal/ent_call/schema`, created by auto-migration at start-up). Logical model and constraints:

| Model | Key constraints | Responsibility |
| - | - | - |
| call | `call_id` primary key; has `state_version`, `caller_device_id?`, `accepted_device_id?`, the deadlines, media times, and a creation lease | main body of the state machine; a terminal row is the archived record |
| state transition record | `UNIQUE(call_id, state_version_after)` | business-loop audit written in the same transaction as the state |
| 1v1 active slot | `user_pubkey` unique; inserted in lexicographic order to prevent deadlock on mutual dials | busy decision and glare arbitration (whoever commits first wins) |
| in-room session | `UNIQUE(call_id, session_id)`; at most one `JOINED` per user | accumulating media facts + `SUPERSEDED` replacement semantics |
| group invitation | `UNIQUE(call_id, invitee_pubkey)` + `invite_deadline_at` | per-member ringing; expires naturally, with no invitation state machine |
| webhook dedup | event id unique, in the same transaction as the business update | an event takes effect exactly once |
| room deletion task | room name unique; written in the same transaction as the terminal state | room deletion is retried until it succeeds; deleting the room revokes all tokens of that room |
| Nostr publish task | task key unique (`<call_id>:<kind>`); written only once the call has reached `RINGING / ACTIVE` | call record event publishing and retry |

The **task table pattern** is the uniform architecture for every "outbound side effect that can fail": the terminal transaction only writes the task atomically, and the worker claims it with a conditional update, retries with exponential backoff and raises an alert on persistent failure;
archiving and downlink notifications never wait for the result of a task.

## 8. Reliability

| Mechanism | Failure surface covered |
| - | - |
| `calls` unique indexes + `creation_lease_until` lease | request replay, concurrent resends, duplicate room creation / slot taking |
| resends by identity fact (`accepted_device_id` / `caller_device_id`) | a lost response after accepting / dialling when the client needs credentials once more |
| persisted deadlines + 5s scan | process restart, lost in-memory timers, hanging state |
| three-channel convergence (section 6) | webhook delay / missed delivery, single-point failure of presence |
| 30s presence reconciliation | drift of the in-room list, failed eject, the call being deleted externally (not found -> fallback terminal state) |
| `state_version` fence | out-of-order / duplicate / cross-channel redelivery of downlink events; the client converges by version and pulls the `GET /calls/active` snapshot for gaps |
| foreground compensation (pull a snapshot on cold start / switching to the foreground / WS reconnect) | lost downlink events and undelivered pushes; the local stop-ringing timer is the fallback for stopping ringing |
| task tables + workers (section 7) | failed room deletion, failed Nostr publishing |

## 9. Security

- **Room access**: a private Stream call + a call token bound to the call (`call_cids`) and to `user_id = pubkey`, signed locally (4.4).
- **Token revocation**: a call token is a stateless JWT and cannot be revoked individually; revocation relies on Eject by user with block + **ending the call as the final revocation** (`room_name = call_id` is never reused). A terminal state triggered by the media side must write the room deletion task in the same transaction.
- **Signing key**: the Stream API secret doubles as the HS256 signing key and the webhook HMAC key, kept as in 4.4; rotating it invalidates all in-flight tokens and webhook verification until both sides are updated.
- **Webhook verification**: HMAC-SHA256 over the raw body (after gunzip) with a constant-time comparison; duplicates are removed by event id.
- **Identity**: the user and `device_id` are always taken from the authentication context (headers set by the gateway) and request fields are not trusted; downlink events and the active snapshot contain no token / `room_url`.
- **Transport**: client-facing endpoints support per-request encrypted transport (NIP-44 wrapped AES key + AES body), see api.yaml; downlink WS events are encrypted per pubkey in the same format when the server private key is configured.
- **Trust boundary**: the service trusts the `Pubkey` header and therefore must be reachable only through the gateway that verifies signatures.

## 10. Runtime parameters (summary)

| Parameter | Value | Description |
| - | - | - |
| creation convergence / first join / join after accepting timeout | 20s | persisted deadline; presence final judgement on expiry |
| ringing / group invitation timeout | 45s | call-level for 1v1, per member for groups |
| session replacement confirmation | 5s (1.5s default for the leave-confirm window of 1v1) | `media.leaveConfirmMs`; absorbs out-of-order events |
| group empty-room grace | 60s | tells "everyone hung up" from "the last person switching networks" |
| call token validity | up to the room lifetime | locally signed (4.4); the domain default is 60s |
| room lifetime | 1v1 2h / group 4h | product maximum call duration + resource reclamation fallback |
| deadline scan / presence reconciliation | 5s / 30s | takeover-capable scan + full snapshot reconciliation |
| presence grace before an absence is trusted | 90s | `media.presenceGraceSec` |
| provider-failure give-up window | 60s | `media.snapshotGiveUpSec` |
| joined-hint rate limit | 3 per call | single-flight presence; failures degrade silently |
| "callee was not alerted" mark rate limit | once per caller -> callee pair (per direction) per 24h | `call.notAlertedHintWindowSec`; Redis `SET NX EX`, shared by all instances (see `[API-008]` in [api.yaml](./api.yaml)) |
| group participant limit | 15 | `call.groupMax` |

## 11. Not verified

The following statements of this document come from code comments and could not be confirmed by running against a real Stream environment: the grants required on the call type, and the exact behaviour of Stream webhook retries and presence consistency.

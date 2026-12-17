# Push and event definitions

This document defines the **wire format** of everything the call service sends out: WebSocket downlink events, push
payloads to the push service, and Nostr call records, including the encryption wrapping. The HTTP contract is in
[api.yaml](./api.yaml) and the response codes in [response-codes.md](./response-codes.md). `CallSnapshot` fields and
the same-named fields of API responses must have the same meaning.

---

## 0. Channels and events

| Channel | Transport | Purpose | Payload |
| - | - | - | - |
| WebSocket | WebSocket downlink (ws-gateway shard streams; Switchboard holder for direct clients) | call signalling (incoming call / end / group banner) | the envelope of section 1, `data` = CallSnapshot |
| Push | push service -> APNs VoIP / FCM | offline wake-up (on iOS through PushKit, which brings up CallKit) | the payload of section 2, `extra` = CallSnapshot as a JSON string |
| Relay | Nostr | call records (chat timeline entries) | the event of section 3 |

| Id | Channel | Identifier | Meaning | Target |
| - | - | - | - | - |
| `EV-001` | WebSocket | `cmd: call.incoming` | incoming call / group invitation | all devices of the callee or the invited member |
| `EV-002` | WebSocket | `cmd: call.end` | wrap-up on this device (not the same as the call having ended, told apart by `state`, see 1.6) | devices that must stop ringing or close the UI |
| `EV-005` | WebSocket | `cmd: call.group.banner` | group call banner; **resent when the room members change** | **all group members** |
| `EV-007` | WebSocket | `cmd: call.toast` | text-only notice (`data` is a toast key, not a snapshot) | people who cannot receive signalling because they are busy: the 1v1 callee, members removed from this group invitation |
| n/a | WebSocket | category `chat-message-notification` | conversation notification (**triggered only by the debug endpoint**, 1.8) | the user or device named by the debug request |
| `Push-001` | Push | `/pushMessage`, `voipData.type: CALL_INITIATED` | incoming call / group invitation wake-up | follows `EV-001`: per device, see 2.5 |
| `Push-002` | Push | `/cancelCall`, `voipData.type: CALL_CANCEL` | wake-up for ending (cancel / hang-up) | follows `EV-002`: only people who are still ringing, see 2.5 |
| `Push-003` | Push | `/pushMessage`, `msgType=7`, **without `voipData`** | missed-call notice (ordinary push, no ringing, "missed call" in the notification bar) | a 1v1 callee / group invitee who rang and did not answer, **regardless of online status** (2.6) |
| `Relay-001` | Relay | kind `104` / `1404` | 1v1 call record (ordinary / burn-after-reading) | both parties |
| `Relay-002` | Relay | kind `1059` gift wrap (containing kind `3042` group message) | group call record: **one `created` on first activation and one `ended` on the terminal state** | group members (holders of the group gen private key) |

Rules:

- **There is only one shape of signalling payload**: the WS `EV-001/002/005`, the Push `extra` (a JSON string that has the same shape once parsed) and the entries of `GET /calls/active` are
  all the `CallSnapshot` of 1.4, so the client maintains only one set of parsing and state-applying logic. The only exception is `EV-007`, which carries no state (see 1.7). The `extra` of `Push-003` is also a snapshot (2.6).
- 1v1 and group share the same set of cmd and are dispatched by the `chatType` in the payload (splitting them would make the same decision twice; the retired ids `EV-003/004/006` are not reused).
- WS and Push may deliver the same version twice, and the client deduplicates through the `stateVersion` fence (1.5).
- Notifications are not queued and not retried; a missed delivery is covered by the client's foreground compensation (pulling the active snapshot on cold start, foreground and WS reconnect) + the local stop-ringing timer.
- The WebSocket channel has **no uplink command** and all business goes over HTTP. The only uplink is the presence of Switchboard itself (consumed only by deployments with `[presence] Enabled`, to end a 1v1 call quickly when an in-call device goes offline).
  A snapshot query triggers no push; `joined-hint` is not a fact and sends nothing directly, but if the presence verification it triggers advances the state (1v1 `CALLER_JOINING -> RINGING`, group `CREATING -> ACTIVE`), the `EV-001` / `EV-005` and
  offline Push of that transition are sent as usual (the same transition as the webhook and the deadline).
- The Switchboard category is the constant **`callsvc`** (not configurable). Switchboard applies no special handling to it (unlike a category that strips the outer envelope when unencrypted), and the envelope shape is always that of 1.1.
  The only exception is the debug conversation notification (1.8).
- Nostr records are published only for calls that entered the publish window (`RINGING` / `ACTIVE`, see 3.4).
- Devices in the room wrap up by the Stream SDK callbacks. `EV-002` is still sent to both 1v1 parties / all group members and devices in the room have mostly wrapped up by the time it arrives, so the version fence handles it; what it really covers are devices that are not in the room and devices that are ringing.

---

## 1. WebSocket downlink

### 1.1 Outer frame (what the client receives)

The server writes each event to the ws-gateway shard streams (go-common `pushstream`), one entry per target pubkey, and only for pubkeys that are
online in the gateway registry. **The frame the client receives has only three fields, `category`, `encrypt_key` (only when encrypted) and `data`**;
the routing fields of the stream entry (target pubkey, device, priority) are consumed by the ws-gateway and are not sent down
(a `pre-` prefix is also stripped from the category).

```json
{
  "category": "callsvc",
  "encrypt_key": "AqB3... (NIP-44 ciphertext, base64)",
  "data": "... see 1.2 / 1.3 ..."
}
```

| Field | Type | Description |
| - | - | - |
| `category` | string | always `callsvc` |
| `encrypt_key` | string | **discriminator**: non-empty = `data` is ciphertext (1.2); empty / missing = `data` is a plaintext event envelope object |
| `data` | object \| string | for plaintext the envelope object of 1.3; when encrypted, a base64 ciphertext **string** |

Routing of the stream entry: one entry per pubkey (when encrypted each person gets their own ciphertext); by default all devices of that pubkey
receive it; a target device or an excluded device is matched by the gateway on the uuid part of the connection key (`<uuid>_<connection time>`);
the priority is always critical (must-deliver: the gateway does not drop it when a connection cannot keep up, it treats such a connection as dead).

### 1.2 Downlink encryption

Enabled when the server private key is configured (the same key and the same switch as HTTP encryption); encryption is per target pubkey. **The wire format is exactly the same as the HTTP encrypted response**, so the client reuses
one decryption path:

| Item | Value |
| - | - |
| symmetric encryption | AES-256-CBC with PKCS7; **IV = the first 16 bytes of the key** (not transmitted) |
| `encrypt_key` | the **32-byte raw symmetric key** wrapped with NIP-44 v2 (server private key x target pubkey) |
| `data` | `base64(AES-CBC(event envelope JSON))`, a JSON string |

Client decryption: (1) unwrap `encrypt_key` with NIP-44 using its own private key + the server public key to get the 32-byte key; (2) decrypt `data` with `AES-256-CBC` (IV = key[:16]);
(3) the plaintext is the envelope of 1.3. On the HTTP side: `encrypt_key` = the response header `x-content-ek`, and `data` = the response body ciphertext.

On encryption failure for a recipient **nothing is sent to that recipient** (never a plaintext fallback) and an error is logged; the recipient is not treated as offline either, so the event does not go out through another channel. `basic.MosaviServiceNsec` is checked at start-up, so in practice this only happens for a public key that is not a valid curve point. The Push channel (section 2) is **not encrypted** (it goes through the push service / APNs / FCM).

### 1.3 Event envelope (`data` after decryption / in plaintext)

```json
{
  "cmd": "call.incoming",
  "occurredAt": 1755492800000,
  "data": { "...": "CallSnapshot" }
}
```

| Field | Type | Description |
| - | - | - |
| `cmd` | string | `call.incoming` / `call.end` / `call.group.banner` / `call.toast` (for the last, `data` is described in 1.7) |
| `occurredAt` | number | server transaction commit time of that version (13-digit milliseconds) |
| `data` | object | `CallSnapshot` (1.4); `callId` / `stateVersion` are inside it and the envelope does not repeat them |

The envelope has no `code` / `msg` (a pure downlink notification) and **never contains `roomUrl` / `token`** (credentials are sent only in successful HTTP responses).

### 1.4 CallSnapshot

Shared by three places (WS `data` / Push `extra` once parsed / the entries of `GET /calls/active`). Fields **appear by state condition**:

| Field | Type | When present | Description |
| - | - | - | - |
| `callId` | string | always | UUIDv4 (also the Stream call id and the CallKit uuid) |
| `chatType` | number | always | `1` = 1v1, `2` = group |
| `conversationId` | string | always | 1v1 = the peer pubkey; group = the groupId |
| `state` | string | always | a state-machine value; the active snapshot contains no terminal state (1v1 returns only `RINGING`), while `call.end` carries exactly the terminal state |
| `stateVersion` | number | always | version fence (1.5), monotonically increasing within one call, 1 when created |
| `isVideo` | boolean | always | |
| `roomExpAt` | number | always | upper bound of the room lifetime (milliseconds) |
| `callerPubkey` | string | 1v1 only | |
| `calleePubkey` | string | 1v1 only | |
| `ringDeadlineAt` | number | 1v1 with `state=RINGING` only | = the server-decided unanswered deadline (start of ringing + 45s) + 15s margin, on the same basis as the `ringDeadlineAt` of the create response. It is only a fallback: normally the server's `call.end` / cancel push at that time wraps up the call; **the client must still start a local stop-ringing timer from it**, close the incoming-call UI at that time, record a missed call, and never ring again |
| `groupId` | string | group only | |
| `creatingDeadlineAt` | number | group `CREATING` only (always present) | the deadline to give up waiting: before room creation the creating deadline, after room creation the initiator's first-join deadline |
| `graceDeadlineAt` | number | group `EMPTY_GRACE` only | |
| `inviteDeadlineAt` | number | group `call.incoming` and the active snapshot only, and only when **the person has a valid, not yet accepted invitation** (the banner and `call.end` do not carry it) | at that time stop ringing and turn into a silent banner (no missed call is produced). It is not given for someone who accepted but has not joined the room, so a snapshot fetched on cold start does not ring again |
| `invitedAt` | number | same as `inviteDeadlineAt` | the time of this invitation round, refreshed on every re-invitation. **Use it to tell invitation rounds apart**: the `inviteDeadlineAt` of an invitation made during "nobody joined" is capped at the overall deadline and equals the first round; the value does not change when the same round is delivered repeatedly over WS, push and the active snapshot |
| `inviterPubkey` | string | same as above | |
| `members` | array | group only (always present) | element structure below; **when the initiator is in the room (`already_in_room`) or on the way in (`joining`) they are always first**, and the rest are grouped by state: in the room -> on the way in -> ringing, ascending by pubkey within a group (an initiator who left and is back in the list only as a ringing invitee is not pinned); a persisted server-side view, and the real-time headcount is whatever the SDK shows after joining. `[]` in a terminal `call.end`; cancel / missed pushes carry the same list as the WS event of the same version |
| `endReason` | string | only the `call.end` sent to the initiator when a group call times out with nobody joining | the localized text of `call_timeout_retry_tip`; omitted for other recipients, events and the active snapshot |
| `calleeNotAlerted` | boolean | only the `call.end` sent to the caller when a 1v1 call times out while ringing (`MISSED`) and every device of the callee reported "not alerted" (friends only, rate-limited per pair, see 1.6) | a structured mark that is always `true`, without text; the client shows its existing "no answer" text. Never on the callee's copy, other events or the active snapshot (`false` is never sent) |

A conditional field that does not apply **does not appear** (the server never sends `null`); a field marked "always" is never missing on any path (the client parses required fields, and a missing field makes it drop the whole message).

`members[]` element:

```json
{ "userPubkey": "<64hex>", "status": "already_in_room" }
```

| `status` | Meaning |
| - | - |
| `already_in_room` | already in the room |
| `already_ringing` | invited and still inside the ringing window |
| `joining` | credentials obtained and on the way into the room: the initiator during `CREATING` (the client requires the first create response to contain the initiator), or **an invitee who accepted but has not yet joined the room** (`/accept` does not delete the invitation row, and one who has not joined within 20s is removed from the list) |

> **Busy people are not in `members[]`.** They were not invited this time at all and are not "people in the call"; the busy list the inviter needs goes through the `busyMembers` field of the `POST /calls` and `POST /invite` responses and is in no event payload:
> it is not call state, and the whole group should not learn who is in a call elsewhere. The busy person themselves still receives the `EV-005` banner (the banner goes to all group members) and can join from it after hanging up the other call.

The payload is **built per recipient**: `inviteDeadlineAt` / `inviterPubkey` contain only the recipient's own invitation.

### 1.5 Version fence (client consumption rules)

For the same `callId`: a received version `<` local -> drop; `=` -> duplicate delivery, drop; `>` -> **apply directly, contiguous or not** (every event is a complete snapshot, so a gap needs no repair and the server does not resend).
The response of a write endpoint carries the version after the commit and also takes part in the fence (for example, after `/accept` returns version 8, a late incoming call of version 7 does not ring again). The active snapshot is pulled only at three moments: cold start / switching to the foreground / WS reconnect.

### 1.6 Event semantics

**`call.incoming`**: `chatType=1` -> bring up the system incoming-call UI and start a stop-ringing timer from `ringDeadlineAt`; `chatType=2` -> group invitation ringing, start a timer from `inviteDeadlineAt` and turn into a silent banner at that time;
the same round (the same `invitedAt`) does not ring twice.

**`call.end`** ⚠️ means "wrap up on this device" and **does not equal the call having ended**; dispatch by `state`:

| `state` | Meaning | Client action |
| - | - | - |
| `ANSWERED` | another device answered and the call is in progress | stop ringing and close the incoming-call UI, **must not record a missed call** |
| `MISSED` | nobody answered | close the incoming-call UI and record a missed call |
| `REJECTED` / `CANCELED` / `ENDED` / `FAILED` | terminated | close all related UI. For groups the terminal state goes to **all group members** (the banner is withdrawn with it) |
| `ACTIVE` / `EMPTY_GRACE` (group) | the call is still going and the person is no longer an invitee (declined / answered on another device / joined the room directly on another device without `/accept`) | stop ringing, keep the banner |

> A `call.end` triggered by leaving a group is **not implemented**: someone who left a group simply disappears from the recipients of the next banner (the group roster).

The persisted end reason enum and `endedAt` are not sent down, and the chat page entries are rendered from the Nostr records (section 3). **A group call timing out with nobody joining is the text exception**: only the `call.end.data` sent to the initiator gains an `endReason`
whose value is the localized text of `call_timeout_retry_tip` (such as "Call timed out. Please try again."), not a key or the server `timeout` enum. The language is chosen from the UA of the initiator's most recent online connection, English when there is no UA;
when i18n is not configured or the entry is missing it falls back to the built-in "Call timed out. Please try again." Other members and other ending scenarios omit the field.

**The "callee was not alerted" mark of a 1v1 ring timeout** (`[API-008]`, see [api.yaml](./api.yaml)): a callee device reports through `POST /calls/{callId}/ring-status` that the incoming call did not alert the user
(iOS do-not-disturb / Focus filtered the system incoming call). **Only between friends**: the callee client sends `callerFriend: true` only when it judges the caller to be a friend, and reports without it / with `false` are not recorded.
When ringing times out and the call moves to `MISSED`, the caller's `call.end.data` carries `calleeNotAlerted: true` only if **every** device of the callee (device directory: online connections plus the devices with
a push token registered at the push service) reported, and this caller -> callee pair has not had the mark within the rate-limit window (`call.notAlertedHintWindowSec`, default 24h); if one device did not report,
the device directory finds nothing or fails, or the pair is rate-limited, the field is absent (when rate-limited the result is exactly a plain timeout). The callee's `call.end` never carries it; the call record is still `timeout`.
**No text and no text key is sent**: on seeing the mark the client shows its existing "no answer" text. It is sent only through the WS `call.end` (`call.end` is not sent by offline push, and the active snapshot contains no 1v1 terminal state).
The mark does not name do-not-disturb / Focus.

**`call.group.banner`**: `state` is `ACTIVE` or `EMPTY_GRACE` (in the grace period it carries `graceDeadlineAt`), there is no `inviteDeadlineAt`, and `members[]` in the payload has the same shape as in 1.4.

**The recipients are all group members**: the banner is a persistent hint on the group conversation page, and the server delivers it by the group roster as is, **without filtering by "whether in the call"**: those in the room, ringing, who declined and who are busy all receive it.
How the banner is displayed for whom (a silent banner / not shown / merged with the incoming-call UI) is a presentation-layer decision of the client.

**Resent as members change**: the banner payload carries `members[]`, and people entering and leaving and newly ringing people all rewrite it; if it were sent only once at activation, the list seen by group members would stay on the first frame forever. Six resend points:

| Trigger | List change |
| - | - |
| someone joins the room (`participant.joined`, including a reconciliation make-up) | that member turns `already_in_room` |
| someone leaves the room (`participant.left`, including a reconciliation synthesis) | that member is removed from the list |
| invitation during a call ([API-005]) | new invitees enter as `already_ringing` (busy people are not invited this time and not listed) |
| **an invitee accepts** ([API-002]) | that member `already_ringing` -> `joining` |
| an invitee declines ([API-003]) | that member is removed from the list |
| **invitation expiry** (deadline scan) | that member is removed from the list from `already_ringing` / `joining` (the latter = not in the room 20s after accepting) |

Rules:

- **Every resend takes `stateVersion` +1**: the fence drops events of an equal version, so a resend without a bump is the same as not sending for the client.
- **The recipients are always the whole group roster**, independent of `members[]`; if the roster query fails the whole banner is dropped (only a warning, the state transition is not affected).
- **The grace period refreshes as usual**: after entering `EMPTY_GRACE` both the room and the banner are kept, the banner is still on the conversation page, so the list must be accurate: list changes caused by a decline / leave / invitation expiry
  are resent in the grace period too, with `state=EMPTY_GRACE` in the payload.
- **When no recipient is available, not even the version moves** (when the roster cannot be obtained).
- **Accepting resends**: `/accept` does not delete the invitation row but only marks it as accepted, so that member turns `joining` in the list and never flickers as missing; the `participant.joined` that follows turns them `already_in_room`.
- **When the call is activated early from a snapshot, the list of the activation frame must contain the caller**: the `joined-hint` and the first-join expiry paths both use a presence snapshot as evidence of presence in the room to activate, and sessions are
  written only by the webhook, so the snapshot-confirmed members in the room are first synthesized into `JOINED` sessions before activation (symmetric with reconciliation synthesizing `left`), and the webhook of the same session that follows is treated as a **pure duplicate delivery**:
  it neither bumps the version nor resends the banner.
- **The overall "nobody joined" timeout**: if nobody other than the initiator joins the room within 45s after activation, the whole group receives `call.end` (`state=ENDED`), and invitees still ringing additionally receive a missed-call notice (`Push-003`) and the cancel push.
  An additional invitation does not reset this timer, and the `inviteDeadlineAt` of an invitation made during the call is capped at the same moment, so the `inviteDeadlineAt` of two rounds may be equal, and the client tells rounds apart by `invitedAt`.
  **The `call.end.data.endReason` of the initiator carries the localized text of `call_timeout_retry_tip` for the client to display directly.**
- **Invitation expiry is triggered by the server scan** (one round every 5s): the expired invitation rows are cleared and the banner is resent, and people who never answered receive an additional missed-call notice (`Push-003`, 2.6, not a WS event). ⚠️ The server
  **does not send a stop-ringing for a timeout**: stopping the ringing of invitees is still done by the client with a local timer based on `inviteDeadlineAt`, and the server is responsible only for the two things the client cannot do: remove the person who timed out
  from the list everyone sees, and advance the empty-room decision at once when the last invitation expires.
- The real-time headcount is still **not shown**: `members[]` is a persisted server-side view, and the real-time headcount is whatever the SDK shows after joining.

### 1.7 Text event (`call.toast`, EV-007)

The dedicated channel for busy notices. The server sends **a key + `code` + parameters + an already localized text** (`toastText`, always present).

```json
{
  "cmd": "call.toast",
  "occurredAt": 1755492800000,
  "data": {
    "callId": "<UUIDv4>",
    "toastKey": "call_callee_voice_request_message",
    "code": 3,
    "toastText": "@@ requests a voice call",
    "params": { "callerPubkey": "<64hex>" }
  }
}
```

| Field | Type | Description |
| - | - | - |
| `callId` | string | 1v1 = this busy unanswered call (the same id as the call record that arrives later); group = that group call |
| `toastKey` | string | the text key, values in the table below |
| `code` | number | the text code, by which the client decides which data replaces the `@@` in `toastText`. `1` is the fixed code: `toastText` is plain text without placeholders; every other value corresponds to one text (see the table). Values are assigned by the server and retired values are not reused |
| `toastText` | string | **always present**. The text already localized to the recipient's language, taken from the cms i18n bundle, with a built-in server text when it cannot be obtained (see the rules below). The **placeholder is always `@@`** (used at any position; guaranteed by the cms entries, and the server sends it as is without processing), filled by the client from `params` by `code` |
| `params` | object | **always present** (`{}` when there is no placeholder). The values of the text placeholders, depending on the key. A pubkey must be resolved to a nickname locally by the client (the server sends no nicknames) |

| `toastKey` | `code` | Text | When sent | `params` (who fills `@@`) |
| - | - | - | - | - |
| `call_group_call_invite_busy_tip` | 2 | @@ started a group voice / video call, but you are in a call and cannot join for now | a group member is removed from this invitation because they are busy (when everyone is busy the call is still created and everyone receives one) | `inviterPubkey` (`@@`), `groupId`, `isVideo` |
| `call_callee_voice_request_message` | 3 | @@ requests a voice call | a 1v1 callee is busy, `isVideo=false` | `callerPubkey` (`@@`) |
| `call_callee_video_request_message` | 4 | @@ requests a video call | a 1v1 callee is busy, `isVideo=true` | `callerPubkey` (`@@`) |

`code = 1` (plain text) is currently used by no event and is reserved for future notices without placeholders; any key not in the table is sent with `1`. A group has only one key, and voice vs video is given by `params.isVideo`.

Rules:

- **`toastText` is always present** (iOS parses it as required, and a missing field makes the whole notice be dropped; the server guarantees the data structure). The order of values: the cms entry in the recipient's language -> the default language `en` when the recipient's language is unknown ->
  the **built-in server text** (the `toastFallbackTexts` of `call_event.go`, consistent with the table above) when i18n is not configured, the snapshot was not pulled or the entry is not registered. **It never sends a half-finished text** (a key is never sent out as text).
- **The placeholders in `toastText` are not filled in.** The "XX" in the text is a nickname, while the server has only the pubkey: nicknames are on the client and may be overridden by a local remark. The server only "translates" and the client "fills the name":
  it resolves the nickname from the `params` for that `code` and puts it into `@@`, without having to translate again.
- **The recipient's language comes from the UA of the recipient's own WS connection**, not the caller's: the text is for the recipient to read, while a different person triggered this delivery. Language selection and rendering happen in the **delivery layer**
  (which is where the recipient is known), so the same text event sent to several people is **sent one by one**, each in its own language.
- **It carries no `stateVersion` and does not take part in the version fence** (1.5). The recipient is not a participant of this call at this moment, and sending a snapshot would feed a call that has nothing to do with them into the client state machine. `callId` is included: the client uses it to match
  the toast with the call record that arrives later and to deduplicate repeated arrivals.
- **The group busy notice (code 2) comes after the group call record `created`**: the client writes "did not join this group call" into the conversation from it, and the "group call started" record must exist first. Members blocked by the busy rule at call creation, and re-invitations made before `created` was sent,
  are first parked in `calls.pending_toasts` and pushed by the worker that publishes `created`, in the same transaction in which it completes its task; a re-invitation after `created` was sent is pushed immediately as usual. A call that ends before activation (dying during `CREATING`, leaving no call record) pushes nothing.
- **WebSocket only, no Push**: busy notices are never pushed.
- **A missed delivery is covered by the call record**: the toast serves immediacy, and the trace is left by the call record of section 3 (1v1 = `chat_call_state: busy`; group = the person is not in `GroupExtra.joined`). So this event is best effort, not queued and not retried.
- A caller who redials N times produces N notices: every call attempt deserves to be known by the callee and the server does not merge them; the volume is bounded by the call creation rate limit.

**Busy is cross-conversation-type**, with unified criteria: (1) has a JOINED session in any non-terminal call; (2) is the caller or callee of a non-terminal 1v1 call (from `CREATING` on); (3) holds a group invitation (ringing, or accepted but not yet in the room);
(4) is the initiator of a group call that is still `CREATING`. People being called / invited and people starting a call also receive this event, not only people already in the room. The 1v1 active slot constrains only 1v1 calls and cannot be used alone to decide busy.

The other texts of the key table **do not go through this channel**:

| `toastKey` | Where the client gets it |
| - | - |
| `call_caller_busy_full_tip` | the HTTP error code `CALLEE_BUSY` (8602) of the caller themselves; **the response `msg` is that key rendered in the caller's UA language**, falling back to the key when the entry is missing |
| `call_group_member_busy_single` / `call_group_member_busy_other` | `busyMembers` of the `POST /calls` and `POST /invite` responses (single-person / multi-person text chosen by count). When **everyone** is busy at start the call is still created and goes through here as well (`busyMembers` = all invitees), and the client enters the call page normally |
| `call_callee_missed_busy_label` (both caller and callee) / `call_group_call_not_joined_label` | the call record bubble in the chat page, rendered from the Nostr record (section 3) |

### 1.8 Conversation notification (`chat-message-notification`, debug endpoint only)

A long-connection conversation notification: from it the client inserts a local system message into the conversation of `chatId`. **It is currently triggered only by the debug endpoint `POST /api/v1/debug/notice` (registered only when `basic.env = "debug"`)**
and is not wired into any business flow; the protocol is defined in the `appnotice` of go-common.

```json
{
  "category": "chat-message-notification",
  "data": { "chatId": "5f1e2d3c...", "content": "The conversation status has been updated", "createdAt": 1791172800 }
}
```

- Differences from 1.1: the category is `chat-message-notification`; it is **plaintext**, and even with `MosaviServiceNsec` configured it carries no `encrypt_key` (the frame shape required by the protocol); `createdAt` is a Unix **second** value.
- Delivery: per user (all online devices) or per device (the gateway matches the device by uuid). Only online connections are targeted, with no redelivery and no push.

---

## 2. Push (push service: VoIP / FCM)

Incoming calls and cancels go through **two different endpoints** of the push service. An incoming call must not be sent to `/cancelCall`: that pipeline only "finds VoIP tokens and sends a cancel" and cannot ring.

| | Push-001 incoming call | Push-002 cancel |
| - | - | - |
| Endpoint | `POST {PushServiceBaseUrl}{PushMessagePath}` (`/pushMessage`) | `POST {PushServiceBaseUrl}{PushCancelVoipPath}` (`/cancelCall`) |
| Routing in the push service | msgType=7 + non-empty voipData -> a DM goes to the high-priority voip-q (`task_type=voip`); a group goes to the CallKit bucket of the group worker | `task_type=voip_cancel` |
| Delivery | iOS APNs VoIP + Android FCM | ⚠️ iOS VoIP tokens only (a gap on the push service side, see section 4) |
| Mute | the push service decides by (recipient, `Pubkey` header) and does not push when muted | mute is not checked (a cancel must arrive) |
| `Pubkey` header | **the caller / inviter pubkey** (the basis of the mute decision and DM conversation location; the push-api does not verify signatures, and the header is a pure declaration) | the service identity is enough (not read) |

Both endpoints connect **directly to the push-api** (`PushServiceBaseUrl`) and not through the gateway: the gateway verifies signatures on these two paths, and with the `Pubkey` header changed to the caller the signature can never match, so every push sent through it would get 401.

**Server-side entry point**: with `moss.pushInternalMessagePath` configured (or the environment variable `CALLSVC_MOSS_PUSHINTERNALMESSAGEPATH`, for example `/internal/pushMessage`), Push-001 and Push-003
are sent to that server-side entry point of the push service instead, with an unchanged payload. A push service can use it to treat call pushes from this service differently from requests on its public `/pushMessage`,
which clients can reach and forge (for example letting incoming calls through do-not-disturb only when they arrive on the server-side entry point). When it is not configured `PushMessagePath` is used.
**Do not configure it before the push service serves that path**, otherwise incoming-call / missed-call pushes fail with 404; to roll back, set it to an empty value. Push-002 (cancel) is not affected.

There is also an **missed-call notice** `Push-003`: the same `/pushMessage` payload as Push-001, just without `voipData` and with `shouldRing=false`; the push service then pushes it as an ordinary DM / group message, not in the VoIP pipeline and without ringing, see 2.6.

The business payload CallSnapshot goes in **`extra` (a JSON string)**: the request structs of both entry points of the push service have no `data` field and an object would be dropped at the entry; `extra` is the only string channel passed through unchanged along the whole chain controller -> worker -> APNs/FCM payload.
After `JSON.parse(extra)` the client gets a structure identical field by field to the WS event `data` and the active snapshot entry.

**Display names `username` / `groupName`**: taken from the `username` (the original name in the initiator's metadata) and `groupName` (the original name in the group metadata) reported by the client on `POST /calls` / `POST /calls/{callId}/invite`, persisted at call creation
(`calls.caller_name` / `group_name`, and `call_invites.inviter_name` for invitations); later cancel and missed pushes read the persisted values too. The receiving end shows them when it finds no local remark.
- `username`: for someone pulled in through `/invite` the incoming call uses the name reported by the **inviter**; every other payload (1v1 / the invitees at call creation, cancel, missed) uses the name reported by the caller. Not reported = an empty string,
  except for the 1v1 missed-call notice (Push-003), which falls back to `"mosavi"`: with both `username` and `content` empty the push service generates an empty title and body, the APNs payload has no `aps.alert`,
  and iOS shows nothing. The 1v1 incoming-call VoIP (Push-001) keeps the empty value, because the iOS client uses a non-empty `username` as the CallKit caller name.
- `groupName`: if it was not sent at call creation and a later `/invite` sends it, it is filled in (only empty values are filled). When it was never reported: the `/pushMessage` group payload falls back to `"mosavi"`, because the push service
  **silently skips the push** (still answering 200) for an empty groupName, and sending an empty string would lose every group incoming / missed call; `/cancelCall` has no such check and sends an empty string.

### 2.1 Push-001 incoming-call payload (`/pushMessage`)

1v1 is sent one by one per target with `chatId` = the **recipient pubkey** (the push service locates the receiver by it; the `chatId` of the payload the client finally receives is rewritten by the push service to the sender, i.e. the conversation peer):

```json
{
  "msgType": 7,
  "chatType": 1,
  "chatId": "<recipient pubkey>",
  "username": "<display name, see the start of section 2>",
  "content": "",
  "eventId": "<callId>",
  "shouldRing": true,
  "members": [],
  "voipData": "{\"uuid\":\"<callId>\",\"handle\":\"<callerPubkey>\",\"type\":\"CALL_INITIATED\"}",
  "extra": "<CallSnapshot JSON string>"
}
```

A group invitation is **one message per invitee** (the payload carries each person's own `inviteDeadlineAt` / `inviterPubkey`, so they cannot be merged): `chatType` = `2`, `chatId` = the groupId, `voipData.handle` = the groupId,
`members` = [that invitee], plus `groupName` (the reported group name, falling back to `"mosavi"` when not reported, see the start of section 2). On this endpoint `chatType` is the **real conversation type** (1/2) and decides routing in the push service.

### 2.2 Push-002 cancel payload (`/cancelCall`)

```json
{
  "msgType": 7,
  "chatType": 4,
  "chatId": "<recipient pubkey | groupId>",
  "username": "<display name, see the start of section 2>",
  "content": "",
  "eventId": "<callId>",
  "shouldRing": false,
  "extra": "<CallSnapshot JSON string>",
  "voipData": "{\"uuid\":\"<callId>\",\"handle\":\"<callerPubkey|groupId>\",\"type\":\"CALL_CANCEL\"}",
  "pushVoipTarget": "allDevice",
  "operateDeviceIDS": []
}
```

| Field | Description |
| - | - |
| `chatType` | on this endpoint it is the **delivery channel marker** (always 4 = CancelCall), not the conversation type; for the conversation type see the `chatType` inside `extra` |
| `pushVoipTarget` | `allDevice` / `mainDevice` (only the ones hit by operateDeviceIDS) / `otherDevice` (excluding operateDeviceIDS); the push service drops the token for an unknown value |
| `operateDeviceIDS` | bare device UUIDs (the connection key cut at the first `_`), compared case-insensitively by the push service; there can be several. For a cancel = the accepting / declining device + the devices the recipient is online on over WS right now (2.5); for a group payload the union of the lists of all recipients (device IDs are unique per device) |
| `members` | carried by group payloads; the target members of this cancel (same name as the snapshot `members` but a different meaning). A DM may omit it (the push service falls back to `chatId`) |

Older versions of the push service apply a 60s idempotency to `/cancelCall` by `voipData.uuid` (a second cancel of the same call within 60s is swallowed); newer versions removed it.

### 2.3 `voipData` (the CallKit payload, a JSON string)

| Field | Value | Description |
| - | - | - |
| `uuid` | callId | **must be a valid UUID** (enforced by CallKit; callId is therefore generated as a UUIDv4) |
| `handle` | 1v1 = the caller pubkey; group = the groupId | the identifier of the other party shown on the incoming-call UI |
| `type` | incoming call `CALL_INITIATED` / cancel `CALL_CANCEL` | the values implemented across the whole push service / client chain |

### 2.4 Delivery rules

- The TTL of `Push-001` should be <= `ringDeadlineAt` / `inviteDeadlineAt`: an expired incoming call that arrives would only "ring for a moment and vanish". ⚠️ **Not implemented**: neither entry point of the push service has a TTL field and this service does not send one;
  expired incoming calls are covered by the client judging expiry by the deadline.
- An iOS VoIP push must be reported to CallKit immediately (enforced by the system), so ending must also go through the VoIP channel.
- The local device is already in a call: the server has already blocked it by the busy rule, so it normally receives no incoming call / invitation; a stray event that was in flight before the block is covered by the client: no ringing, banner only.
- Covering a missed cancel: the client stops ringing locally by the deadline (Android in particular relies on this, because the cancel is sent only to iOS VoIP tokens on the push service side, see section 4).
- The banner (EV-005) produces no Push, with "non-disturbing" semantics: an offline user pulls the snapshot the next time the app is in the foreground.
- The mute decision of a group incoming call is made per member in the push service group worker; devices with a VoIP token receive a CallKit push and the other devices an ordinary notification.

### 2.5 When it is sent: trigger scenarios and recipients

`Push-001` follows the WS event and is **split by device**: every delivery of `EV-001` sends `/pushMessage` for all recipients and uses `pushVoipTarget=otherDevice` + `operateDeviceIDS` to exclude the devices on which the recipient is online
in the Switchboard connections right now (the same lookup as for the cancel below): **online devices go only through WS and offline devices only through push**; this needs the voip / group worker of the push service to filter by device (as `/cancelCall` does). When the connections cannot be
queried nothing is excluded (better a duplicate than a missed delivery). Excluded devices are recorded as "received this call over WS only" (Redis `callsvc:voip-wsonly:<callId>`, TTL 6h), and the cancel excludes them too: they never received the incoming-call VoIP and are not pushed even if they are offline by then.
Setting `moss.pushIOSAlwaysVoip` stops excluding online devices that are known to be iOS (an iOS app in the background is suspended while its WS connection still counts as online and cannot receive a WS frame), and the cancel is then sent as well, paired with the incoming call.

`Push-002` cancel **is sent only to people who are still ringing right now, regardless of online status**: every iOS VoIP push must be reported to CallKit, and pushing to a device that has already declined / accepted / hung up brings the incoming-call UI up again; conversely a background app woken by the incoming-call VoIP still needs the cancel
to dismiss the system call UI even if it is connected over WS. It is implemented as the internal event `call.ring_cancel` (not through WS) whose recipients are given precisely by the sender, and **only people who actually received the incoming-call VoIP of this call (the Push-001 was accepted) are kept**
(`VoipRungStore`, Redis `callsvc:voip-rung:<callId>`, TTL 6h; nothing is pushed when no record can be found): people whose incoming-call push was not accepted, and devices that were online at the incoming call and rang over WS only, never received a VoIP and are wrapped up by the WS `call.end`
(Apple PushKit documentation: do not cancel the call by push after the initial push, communicate over the already established connection). **On top of that, devices that are online on WS right now are excluded per device**: before the cancel, the Switchboard connection set `switchboard:pubkey:<pubkey>` is queried for each recipient, the member
`<uuid>_<connection time>` is cut to the bare uuid, merged with the accepting / declining device and handed to the push service as `pushVoipTarget=otherDevice` + `operateDeviceIDS` (which excludes by the device a VoIP token belongs to, `push_tokens.device_id`, compared case-insensitively). The reason: a device that
was offline at the incoming call is woken by the VoIP and connects to WS, and the WS `call.end` and the cancel VoIP are sent at the same time at the end; the client first ends CallKit on `call.end`, and the cancel VoIP that arrives later must again be reported to CallKit as iOS requires, so the incoming-call UI flashes once more.
When all VoIP devices registered by a recipient are online (`/queryDevices` of the push service is queried) the person is skipped as a whole; when `/queryDevices` is not configured or fails it is sent as usual (the push service sends nothing when no token is left after the exclusion). When the connection query fails the original behaviour is kept and the cancel is pushed as usual (only the accepting / declining device is excluded) and a Warn is logged.
Each cancel logs one line `[Push] ring cancel plan` with `rung` (number of people who received the incoming-call VoIP), `onlineExcludedDevices`, `skippedAllOnline`, `routeLookupFailed` and `pushed`. `moss.pushIOSCancelSkipAwake` additionally skips iOS devices that fetched the active snapshot while ringing (the app is awake and wraps up by the WS `call.end`).
⚠️ The online decision (Switchboard connections) and the WS delivery (gateway registry) each do their own lookup, so there is a race: a device that connects after the lookup receives nothing from either side and relies on the client pulling `/calls/active` after connecting and on the local deadline; a device with a leftover entry (connection dropped, member not cleaned up) likewise receives nothing from either side.
`Push-003` is the exception: the server sends it separately at the moments of the last three rows of the table below, regardless of online status (2.6). The `EV-005` banner and the `EV-007` toast are never pushed.

| WS event | Scenario | Recipients | Push |
| - | - | - | - |
| `EV-001` | a 1v1 call enters `RINGING` (the caller joined the room: webhook / `joined-hint` verification / first-join expiry verification, three paths into the same transition) | the callee | Push-001, `chatType=1`, `chatId` = the callee |
| `EV-001` | first activation of a group | each initial invitee, one per person | Push-001, `chatType=2`, `members` = [the person] |
| `EV-001` | invitation in the room ([API-005]) | each new invitee, one per person | same as above |
| `EV-002 ANSWERED` | one device of a 1v1 callee answers | the callee's other devices (still ringing) | Push-002, `pushVoipTarget=otherDevice`, `operateDeviceIDS` = [the accepting device] |
| `EV-002` terminal | a 1v1 call that was `RINGING` before the transition and was not declined by the callee (caller cancels / caller redials / nobody answers / caller dropped while ringing / room invalid) | the callee (all devices are ringing) | Push-002, `allDevice` |
| `EV-002 REJECTED` | a 1v1 callee declines on one device | the callee's other devices (still ringing) | Push-002, `otherDevice`, `operateDeviceIDS` = [the declining device]; not pushed when the declining device is unknown |
| `EV-002` terminal | a 1v1 call ends after connection (hang-up / network / join timeout after accepting), `FAILED` (the callee never rang) | n/a | **not pushed** (nobody is ringing) |
| `EV-002 ACTIVE` | a group invitee declines (before accepting) | the person's other devices | Push-002, `otherDevice` = [the declining device] |
| `EV-002 ACTIVE` | a group invitee accepts on one device (while ringing) | the person's other devices | Push-002, `otherDevice` |
| `EV-002 ACTIVE` | a group invitee joins the room directly without `/accept` | n/a | **not pushed** (the joining device is the call device) |
| `EV-002 ENDED` | a group call ends (the initiator left early / nobody joined in time / reconciliation / room invalid and so on, the same batch as Push-003) | invitees who are still ringing (not accepted) | Push-002, `members` = these people; other members are **not pushed** |
| (accompanies a 1v1 `EV-002`) | a 1v1 terminal state that was `RINGING` before the transition and not declined by the callee (caller cancels / nobody answers / caller dropped while ringing / room invalid) | the callee | **Push-003**, `chatType=1`, `Pubkey` header = the caller |
| (accompanies a group `EV-002 ENDED`) | when a group ends people are still ringing (the initiator left early / nobody joined in time / room expired / room invalid) | invitees who are still ringing (not accepted) | **Push-003**, `chatType=2`, `members` = these people |
| (no WS event) | a group invitation expires (deadline scan) | invitees who never answered (a timeout of someone who accepted but did not join the room does not count) | **Push-003**, same as above |

**Troubleshooting**: this service logs **only push failures** (`[Push] ...`) and not successes. Whether a push was really sent and to how many people is seen in the push service: the request log of the push-api (`path=/pushMessage` / `/cancelCall`) and the log of its VoIP cancel worker.

### 2.6 Push-003 missed-call notice (`/pushMessage`, ordinary push)

When a callee / invitee **rang and did not answer**, a "missed call" is left in the notification bar. It is a different thing from the `Push-002` cancel: the cancel makes an already brought-up incoming-call UI go away, while the missed-call notice is a reminder left in the notification bar afterwards.

**The payload is unified with Push-001** (the same constructor); only these fields differ:

| Field | Push-001 incoming call | Push-003 missed-call notice |
| - | - | - |
| `voipData` | `{"uuid","handle","type":"CALL_INITIATED"}` | `""`: with it the push would enter the VoIP pipeline and bring up CallKit on iOS |
| `shouldRing` | `true` | `false` |
| `username` (1v1, not reported) | `""` (the CallKit caller name stays generic) | `"mosavi"` (otherwise iOS shows no notification) |

The rest is as in 2.1: `msgType=7`; `chatType` is the real conversation type; 1v1 is one message per person with `chatId` = the callee, a group is one message with `chatId` = the groupId, `members` = the recipients and `groupName` as in 2.1; `eventId` = callId; the `Pubkey` header is taken by the same rule
(1v1 = the caller, by which the push service decides mute and writes it as the `chatId` of the client payload; when the group payload has no inviter the service identity is kept); **`extra` = the snapshot of 1.4**: for 1v1 the terminal state (`CANCELED` / `MISSED` / `FAILED` / `ENDED`), for a group ending `ENDED`,
and for a group invitation expiry the state at that time (`ACTIVE` / `EMPTY_GRACE`, without `inviteDeadlineAt`).

```json
{
  "msgType": 7,
  "chatType": 1,
  "chatId": "<callee pubkey>",
  "username": "<display name, see the start of section 2; \"mosavi\" for a 1v1 notice without a reported name>",
  "groupName": "",
  "content": "",
  "eventId": "<callId>",
  "shouldRing": false,
  "members": [],
  "voipData": "",
  "extra": "<CallSnapshot JSON string, state = CANCELED / MISSED / ...>"
}
```

**Client recognition**: `msgType=7` with an empty `voipData` is a missed-call notice (the only call push sent by this service without `voipData`); render "missed call" from the conversation and call type in the `extra` snapshot, and the local ringing that is still on can also be stopped from the snapshot (the version fence applies as usual).

Rules:

- **It does not look at online status**: it is not signalling but a reminder left in the notification bar. Online devices already have the `call.end` of the same terminal state on WS with the same snapshot version, which is dropped by the version fence and does not change state twice.
- Sent only for "rang and did not answer": a 1v1 callee who declined, a caller who cancelled before joining the room (the callee never rang), a busy call, group members who accepted but did not join the room, and members who were not invited because they were busy, all get none.
- It does not replace `Push-002`: an offline iOS device receives both (first the CallKit cancel, then the notification).
- A send failure is only logged as `[Push] ...` and not retried (the same as "notifications are not queued and not retried" in section 0).

---

## 3. Relay (Nostr call records)

Sent asynchronously by the publish task (enqueued in the same transaction, retried with exponential backoff; it counts as failed only when all relays fail, and partial success is not resent). Events are signed with the **server key**.

**A group call has two records**: `created` is enqueued on first activation (the first member joins the room) and `ended` on the terminal state; a 1v1 call has only the terminal one. Without `created`, a group member who is offline or whose process was killed would see no trace on the chat page before the whole
call ended (the banner is WS-only and does not enter history). Reviving from the grace period does not resend `created`; a call that dies during `CREATING` has neither.

> The relay handshake carries `User-Agent: OS/server AppName/Mosavi-Call-Service`, only to identify this service; it claims no client version.

### 3.1 Event structure

**Two delivery forms**: a 1v1 record is a plaintext event delivered directly to the relay; a group record is an ordinary group message sent by the server on behalf of someone and goes through an NIP-59 gift wrap.

```
gift wrap  kind 1059            <- this is what is sent to the relay
  pubkey   a one-time random key (the server public key never appears on the relay)
  tags     ["p", group gen pubkey]   delivery index
           ["k", "3042"]             shows without decryption that it holds a group message
           burn-after-reading: ["l","disappearing"] ["expiration",...] ["ttl",...]
  content  nip44( seal )
    |
    +- seal   kind 13, signed by the server, no tags     <- proves "really sent by the server on behalf of someone"
         content  nip44( rumor )
           |
           +- rumor  kind 3042, pubkey = the server public key, **not signed**   <- the call record itself
                tags: id / p / msg_type / nonce / extra / version / replace
```

| Item | 1v1 (Relay-001, plaintext event) | Group (Relay-002, the rumor inside the gift wrap) |
| - | - | - |
| `kind` | `104`; burn-after-reading `1404` | always `3042` (outer wrap `1059`); **there is no "group burn-after-reading kind"** |
| `pubkey` | the server Nostr public key | the same (the wrap layer uses a one-time key); taken from the configuration `nostr.RequestPubkey`, derived from the signing private key when not configured |
| `created_at` | **the publish time** (`nostr.Now()`; a retry re-signs, so it can drift under backoff; it is not the call end time) | the same; the `created_at` of the wrap is also **pinned to the current time**: NIP-59 by default rolls it back randomly by up to 6h, which would make clients pulling incrementally by `since` miss it altogether |
| `content` | `"voice call"` / `"video call"` | `"group call"` |
| tag `p` | two: the caller pubkey and the callee pubkey | one: the group gen pubkey; **it must be obtainable**: the whole wrap is encrypted to it, and when it cannot be obtained an error is returned and the task backs off and retries |
| tag `id` | n/a | the groupId |
| tag `msg_type` | `"7"` | `"12"` |
| tag `extra` | a `DMExtra` JSON string (3.2) | a `GroupExtra` JSON string (3.2) |
| tag `nonce` | n/a | a 10-digit random number: a rumor is not signed, two group messages with the same content in the same second would collide on id, and relay deduplication by id would swallow the later one |
| tag `version` | n/a | always `"1.0.0"` (the lowest client version): a client displays a message whose version is higher than its own as "an upgrade is needed to view it", so it must not be higher than the client versions in use |
| tag `replace` | n/a | the initiator pubkey: the signature replacement for a message sent on behalf of someone; the client uses it in place of `event.pubkey` to render "who sent this", otherwise the whole record would display as sent by the server account |
| tag `i` | **always present**: `sha256(the two pubkeys sorted and concatenated)`, the identifier of this 1v1 conversation, with the same role as the `id` tag of group records. ⚠️ Unrelated to burn-after-reading: it also happens to be the `chatId` in the path of the burn-after-reading endpoint (`moss.ephemeralPath`), but this service computes it locally | n/a (the groupId is already in the `id` tag) |
| tag `l` / `expiration` / `ttl` | burn-after-reading only, on the event itself: `"disappearing"` / `unix seconds (now + ttl + 30d)` (30d is the grace for offline devices to pull later) / ttl in seconds | burn-after-reading only, on the **gift wrap** (the relay recognizes only that layer, and putting them inside the ciphertext is the same as not putting them, so nothing is deleted on expiry) |

Whether burn-after-reading applies is decided by the burn-after-reading configuration read from `moss.ephemeralPath` (`ttlSecs > 0` and enabled); a failed configuration query **degrades to an ordinary record** that is published as usual (better to keep too much than to lose one). The `104`/`1404` of 1v1 are not encryption variants, and the content of both is plaintext; the group record as a whole is ciphertext that only members holding the group gen private key can open.

> The client version plays no part: when the conversation has burn-after-reading on, the record always carries `l` / `expiration` / `ttl`.

### 3.2 `extra` content

**`DMExtra`** (the field names are an existing contract, do not change them):

```json
{
  "chat_call_state": "ended",
  "chat_call_type": "video",
  "duration": 33113,
  "caller": "<pubkey>",
  "callee": "<pubkey>"
}
```

| Field | Values | Description |
| - | - | - |
| `chat_call_state` | `declined` / `canceled` / `timeout` / `busy` / `ended` | mapping in 3.3. `created` is used only by group records |
| `chat_call_type` | `voice` / `video` | |
| `duration` | milliseconds | **the overlap of the time both parties were really in the room together**: computed as the intersection of the in-room intervals in `call_sessions`, so if one party leaves first it stops at that moment; always `0` for a call that never connected; when session data is unavailable it falls back to `endedAt - connectedAt` (better too long than missing). ⚠️ Milliseconds, not seconds |
| `caller` / `callee` | pubkey | |

**`GroupExtra`**: `chat_call_state` (`created` / `ended`) / `chat_call_type` (always `"group"`) / `caller` (the initiator) / `joined` (the member pubkeys that **have ever been in the room**, de-duplicated and ascending). There is no duration.

`joined` exists because a group record is a single event shared by the whole group, and without this list there is no way to tell who did not come in. **Members not in `joined` are rendered as "did not join this group call"** (`call_group_call_not_joined_label`): people removed from the invitation because they were busy are hit first,
but it applies to everyone who did not come in. The list is taken from all intervals of `call_sessions` (publishing happens after the terminal state, when nobody is JOINED any more). `joined` is always an array: when the query fails it is `[]` and the record is still published.

### 3.3 Terminal state -> `chat_call_state`

| `endReason` | `chat_call_state` | Description |
| - | - | - |
| `reject` | `declined` | the callee declined |
| `cancel` | `canceled` | the caller cancelled |
| `timeout` | `timeout` | nobody answered within 45s |
| `busy` | `busy` | **the other party is in a call and the call was rejected on the spot**. The 1v1 record carries both parties as `p` tags, so one event enters the timelines of both and both sides render "busy, unanswered" (`call_callee_missed_busy_label`). ⚠️ It must not be merged into `timeout`: that is "nobody answered" and is not the same as busy |
| `hangup` / `network` / `room_expired` / `meeting_ended` / `join_timeout` / `caller_left` / `room_unavailable` / `callee_unreachable` / `provider_unavailable` | connected before (`connected_at` has a value) -> `ended`; otherwise -> `canceled` | **split by whether the call ever connected, not by reason**: `ended` carries `duration`; `canceled` always has a `duration` of 0 and has no text of its own. Example: the callee has just answered and the caller hangs up at the same time (`ANSWERED -> ENDED hangup`) is recorded as `canceled`, not shown as "Call 00:00" |
| `create_failed` / `first_join_timeout` | n/a | **not published** (3.4) |
| group first activation (the first member joins the room, not a terminal state) | `created` | `joined` is the people who have been in the room when this record is sent (the record is sent by a background task and on a retry it may be later than the activation, so the list may include people who joined after it) |
| group `timeout` (nobody joined in time) / `empty_timeout` / `caller_left` / `room_expired` / `room_unavailable` / `provider_unavailable` / `hangup` / `network` / `meeting_ended` | `ended` | `caller_left` = the initiator left before the first invitee joined the room, and `joined` has only the initiator |

### 3.4 Publish window

Records are published only for calls that have entered `RINGING` / `ACTIVE`; calls that fail already in `CREATING` / `CALLER_JOINING` (`create_failed` / `first_join_timeout`) produce no event: the call was never really placed and the chat page leaves no trace.
The group `created` task is written in the transaction that enters `ACTIVE`; `ended` is written by the terminal transaction according to this.

**Exception: `busy` is always published.** A call rejected as busy never created a room and never rang, so by the window above it should not be published; but the whole point is that an incoming call being "swallowed silently without any trace" must leave a trace, so such a call is
**born terminal** (`MISSED` + `end_reason=busy`, takes no active slot, creates no room and writes no deadline) and the publish task is written in the same transaction.

---

## 4. Known limitations

- **The push service `voip_cancel` worker sends only iOS VoIP tokens**: Android (FCM) does not receive the cancel; until that is fixed Android relies on the local stop-ringing at the deadline.
- **Older push service versions apply a 60s `voipData.uuid` idempotency to `/cancelCall`**: they swallow a second legitimate cancel for the same call within 60s (for example the whole-call end less than 60s after "stop the person's other devices"); newer versions removed it.
- **No TTL on Push-001**: neither push entry point has a TTL field (see 2.4).
- **The business payload goes in `extra` (a string) instead of `data` (an object)**: using `data` would need the request structs of both push entry points to gain a `data` field and pass it through the whole chain.
- **Push payloads are not encrypted**: WS downlink is encrypted, while Push goes through the push service in plaintext.
- **`/cancelCall` outer `chatType`** is a channel marker (always 4) and shares its name with the snapshot `chatType`, which is a naming ambiguity on the push service side.
- **The Nostr `created_at`** is the publish time, so under retry backoff it can differ from the call end time, which can affect chat ordering.
- **The recipient language of toast texts** is read from an internal Switchboard key, `switchboard:conn:<pubkey>:<deviceID>` (field `user_agent`, TTL 24s, refreshed on ping), whose deviceID has the same value as the member of `switchboard:pubkey:<pubkey>`;
  the device directory (ring-status hint) also lists online devices from it. This structure has no cross-service contract guarantee: when it cannot be read, toasts silently fall back to "send the key only" and the device directory is left with only the `push_tokens` source.

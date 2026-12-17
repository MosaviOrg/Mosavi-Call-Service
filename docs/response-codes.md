# Response codes

The business response codes of the call service. They are referenced by the response sections of
[api.yaml](./api.yaml). The authoritative definitions are in `internal/model/xerror/xerror.go`.

## Conventions

- Every response has HTTP status **200**. Success or failure is told by the `code` in the body
  (`{code, msg, data}`), following the code system of the other Mosavi HTTP services.
- Short codes use a two-letter prefix plus a three-digit number, `XX-NNN`:
  - `SUCCESS`: success (`code = 0`, no number)
  - `VE-NNN`: validation error (parameters / authentication)
  - `SE-NNN`: system error
  - `BE-NNN`: business error
- Several places can return the same business scenario with the same number (for example every "the current state does not allow it"
  maps to `8610`), so clients identify the scenario by `code`.
- The enum name column is the readable name used in the descriptions of [api.yaml](./api.yaml) (such as `CALLEE_BUSY`);
  the integer is assigned by this table.

### Number ranges

| Range | Use |
| - | - |
| `8400-8499` | parameter / authentication errors (VE) |
| `8500-8599` | system errors (SE) |
| `8600-8699` | business errors (BE) |

Changing a range only changes the numbers; enum names and meanings stay.

## Code list

| Short code | Enum name | code | Scenario | Client handling |
| - | - | - | - | - |
| SUCCESS | `SUCCESS` | 0 | success | n/a |
| VE-001 | n/a | 8400 | parameter validation failed (also: an encrypted request body above 2 MiB of ciphertext) | generic toast |
| VE-002 | n/a | 8404 | missing pubkey | log in again |
| n/a | `DECRYPT_REQUEST_FAILED` | 6409 | request decryption failed / no key configured / public key missing | check the local encryption implementation and the `Pubkey` header; **do not** retry in plaintext |
| SE-001 | n/a | 8501 | internal server error | generic toast |
| SE-002 | n/a | 8502 | database error | generic toast |
| BE-001 | `CALLER_BUSY` | 8601 | the caller side is busy, by the unified criteria below; **returned for both 1v1 and group start** | toast "you are in a call"; `data` carries `callId + state` of the occupying call, which can be used to offer "end the previous call and dial again" |
| BE-002 | `CALLEE_BUSY` | 8602 | the other party is busy, by the same criteria, **regardless of private or group chat**; people being called / invited by someone else also count | toast with `call_caller_busy_full_tip`; **the response `msg` is already that text rendered in the caller's language**. The server also sends `EV-007` to the **callee** (who receives no incoming-call event) and writes a busy call record so that **both** conversations show one "busy, unanswered" entry. `data.callId` is **this busy unanswered call**, not the call the callee is in |
| BE-013 | `CALL_GLARE_LOST` | 8613 | lost a mutual dial: the call occupying the slot is exactly the one the peer placed to me | **drop this outgoing-call UI, keep the incoming call ringing, and show no busy notice**; `data.callId` is the winning call |
| BE-003 | `CALL_CREATING` | 8603 | the 1v1 creation of the same caller + callee + device is still in progress | **resend the same request unchanged** later; no new call is created |
| BE-004 | `CALL_RATE_LIMITED` | 8604 | the creation rate limit was hit | tell the user the operation is too frequent; retry later **as a new operation** |
| BE-005 | `ROOM_CREATE_FAILED` | 8605 | room creation is confirmed failed and the record entered FAILED (currently has no producer, see the notes) | toast "failed to set up the call, please redial"; redialling is a new start |
| BE-006 | `CALL_ALREADY_ANSWERED` | 8606 | 1v1 `/accept`: another device has already answered | close the incoming-call UI, **do not request credentials**, show no error (normal multi-device behaviour) |
| BE-007 | `GROUP_CALL_CREATING` | 8607 | the call of the same group is being created and the result is undetermined | **resend the same request unchanged** later |
| BE-008 | `PARTICIPANT_LIMIT_REACHED` | 8608 | group participant limit: on creation, the initiator + the invitees ringing this time exceed the limit (rolled back, no room); on join / re-start, in the room + the valid invitations of others (ringing + joining) reached the limit, with the person's own invitation not counted; on invite, adding this round would exceed the limit (the whole request is refused) | toast "the call is full"; the banner is kept so the user can retry later |
| BE-009 | `CALL_PARTICIPANT_REQUIRED` | 8609 | the inviter is not a current member in the room | toast "please join the call first" |
| BE-010 | `CALL_STATE_INVALID` | 8610 | the current state does not allow the operation (call ended / connected / past the join deadline after accepting, not a participant, not the accepting device, invitation expired, and so on) | converge the local UI by `data.state + stateVersion`; show no error toast |
| BE-011 | `NOT_GROUP_MEMBER` | 8611 | the caller or any invitee is no longer a current group member | toast "no longer in this group" and remove the call entry / banner |
| BE-012 | `INVITE_RATE_LIMITED` | 8612 | the group invitation rate limit was hit | tell the user the operation is too frequent; retry later |
| BE-014 | ~~`GROUP_ALL_INVITEES_BUSY`~~ | 8614 | retired: when all invitees are busy the call is still created and the initiator waits alone in the empty-room grace period; the busy list is always in `busyMembers` | the number is not reused; a client that still receives it handles it as a generic failure |

The unified busy criteria (any one makes a person busy): (1) has a JOINED session in any non-terminal call; (2) is the caller
or callee of a non-terminal 1v1 call (from `CREATING` on); (3) holds a valid group invitation (ringing, or accepted but not yet in the room);
(4) is the initiator of a group call that is still `CREATING`.

Codes per endpoint:

| Endpoint | Codes |
| - | - |
| `POST /calls` (1v1) | VE-001, `CALLER_BUSY`, `CALLEE_BUSY`, `CALL_GLARE_LOST`, `CALL_CREATING`, `CALL_RATE_LIMITED`, `ROOM_CREATE_FAILED` |
| `POST /calls` (group) | VE-001, `CALLER_BUSY`, `NOT_GROUP_MEMBER`, `GROUP_CALL_CREATING`, `CALL_RATE_LIMITED`, `ROOM_CREATE_FAILED`, `PARTICIPANT_LIMIT_REACHED` |
| `POST /accept` | `CALL_ALREADY_ANSWERED` (1v1), `NOT_GROUP_MEMBER` (group), `PARTICIPANT_LIMIT_REACHED` (group), `CALL_STATE_INVALID` |
| `POST /end` | `CALL_STATE_INVALID` |
| `POST /invite` | VE-001, `CALL_PARTICIPANT_REQUIRED`, `NOT_GROUP_MEMBER`, `INVITE_RATE_LIMITED`, `CALL_STATE_INVALID`, `PARTICIPANT_LIMIT_REACHED` |
| `POST /joined-hint` | no business failure code: in a non-applicable state it always returns `SUCCESS` with the current state; a non-participant gets the generic platform permission code |
| `POST /ring-status` | VE-001, `CALL_STATE_INVALID` (not the callee of a 1v1 call / not ringing / unknown call); a report that is not recorded (not a friend, store unavailable) still returns `SUCCESS` |
| `GET /calls/active` | no business failure code (`calls` is an empty array when there is no call) |

## Client handling principles

1. **A failure does not mean a toast.** `CALL_ALREADY_ANSWERED` (8606) and `CALL_STATE_INVALID` (8610) mostly come from **normal races**
   (another device answered first, the peer already hung up, the system already judged a timeout), and the client should **converge its UI silently** by
   `data.state + stateVersion` without reporting an error to the user.
2. **Tell three kinds of retry apart** (the client holds no idempotency key, and "continuing" means resending the same request unchanged):
   - **resend unchanged to continue** (result undetermined): `CALL_CREATING` 8603 / `GROUP_CALL_CREATING` 8607
   - **retry as a new operation** (the result is determined to be a failure): `CALL_RATE_LIMITED` 8604 / `ROOM_CREATE_FAILED` 8605
   - **do not retry**: `CALLER_BUSY` 8601 / `CALLEE_BUSY` 8602 / `CALL_GLARE_LOST` 8613 / `PARTICIPANT_LIMIT_REACHED` 8608
3. **The retry pace is up to the client.** The server does not send a suggested wait time: such a number would not be followed strictly and would add one more
   external contract; a few hundred milliseconds is enough for "continue" codes, and rate-limit codes back off until the user's next action.
4. **Also advance the local version on a business failure**: a failure response for which the server has located the call carries `callId + state + stateVersion`,
   and the client should apply that version before handling the UI, so that a later downlink event with an old version does not pull the UI back to an old state.
5. **`CALL_GLARE_LOST` (8613) and `CALLEE_BUSY` (8602) are two different things, do not merge them**:
   the former is a lost mutual dial: the call occupying the slot **is exactly the one the peer placed to me**, which is necessarily in flight or already arrived, and showing "the other party is busy"
   would give the user two contradictory screens at once, "cannot get through" and "someone is calling in"; the client always drops this outgoing-call UI, keeps the incoming call ringing and shows no busy notice.
   The latter means the other party really is in a call with a third party, and is a normal toast.
   **The server makes this distinction** (the `(caller, callee)` of the conflicting call being exactly the `(callee, caller)` of this request means a mutual dial),
   and the client no longer guesses from "whether the device already has an incoming-call UI for that peer": that guess is always wrong while the incoming call has not yet arrived.

## The msg of failure responses

**`msg` is always a user text rendered in the language of the requester.** The language is taken from the `Language/` segment of the request UA and the text from the
cms i18n bundle; internal diagnostic strings go only to server logs. Requests rejected directly by middlewares (missing `Pubkey` / `Device-Id`, `6409` decryption failure) are rendered the same way.

| code | text key used by `msg` |
| - | - |
| 8602 `CALLEE_BUSY` | `call_caller_busy_full_tip` ("the other party is in a call, please call again later") |
| 8604 `CALL_RATE_LIMITED` / 8612 `INVITE_RATE_LIMITED` | `call_rate_limited_tip` |
| 8611 `NOT_GROUP_MEMBER` | `universal_group_chat_not_member_toast` |
| 8601 `CALLER_BUSY` | `call_self_busy_tip` ("you are in a call, please end the current call before dialling"); **when cms has not registered it, it falls back to the generic error + error code on the last row** |
| 8608 `PARTICIPANT_LIMIT_REACHED` | `call_participant_limit_tip` ("the call is full"); when not registered it falls back to the generic error + error code in the same way |
| 8610 `CALL_STATE_INVALID` | `call_state_changed_tip` ("the call has ended or its state has changed"); when not registered it falls back to the generic error + error code. The client should still follow principle 1 and converge silently without a toast |
| all others | `universal_fallback_action_failed_with_error_code_tip` **+ the error code**, for example "Operation failed, please try again later.\nError code: 8604" |

- When an entry is missing (i18n not configured / the bundle was not pulled / cms has not registered it), `msg` falls back to the **key itself**, from which the client can use its local text table;
  it never degrades to an internal diagnostic string. 8601 / 8608 / 8610 are the exception: when the dedicated key is missing they first fall back to the generic error + error code, and when all are missing to the key of the generic error.
- A literal `\n` in an entry is rendered as a real line break.
- The client **still branches on `code`** (whether to show a dialog, converge or retry); `msg` is only for display and plays no part in decisions.

> **`6409` is deliberately outside the 8xxx range**: it is the cross-service code of encrypted transport and has the same value in
> `Mosavi-Go-Common/xerror` and the other Mosavi HTTP services. The client already handles it uniformly, and giving it an 8xxx number of its own would only add one more branch.
> The response body of this code is **plaintext**: when decryption fails the client could not decrypt anyway.

> **Retired codes**: 8405, `IDEMPOTENCY_MISMATCH` (8410), 8615 and 8616 are not used, and **their numbers are not reused**,
> so that a client never shows the text of an earlier meaning for a new one. The client version is never checked: there is no
> "app version too low" or "version incompatible" response.
>
> **`ROOM_CREATE_FAILED` (8605) currently has no producer**: since the idempotency key was retired, the scanner releases the active slot in the same transaction
> in which it marks a call whose room creation failed as `FAILED`, so a client resend no longer hits it and directly creates a new call and succeeds, which is better for the user than "failed, please redial".
> The cost is that when the provider is unavailable for a long time the client keeps retrying and receiving `CALL_CREATING` with no termination signal. To restore that signal,
> add a limit on creation retry count / time window, not an idempotency record.

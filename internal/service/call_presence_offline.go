package service

import (
	"errors"
	"strings"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/repo"
)

// Ending a 1v1 call quickly when a device goes offline (this service only, Switchboard is unchanged).
//
// Background: after the callee process is killed, the surviving side has to wait about 22s for Stream before it learns the call ended (the SFU judging the leave
// + LeaveConfirm + snapshot). Switchboard, however, records `client closed` within 0.24-0.9s of the process being killed and,
// after a 1s debounce, broadcasts an offline presence to the services (go-common svcstream). This file turns that presence into grounds for ending the call.
//
// Consequence: when a device in a call goes offline for any reason (closed or read timeout) and the same device does not reconnect within the confirmation window, the
// 1v1 call is ended, regardless of whether the media side is still in the room (a WS drop with media still connected is ended as well).
//
// Only ANSWERED / CONNECTED (accepted) are handled. The ringing phase (CALLER_JOINING / RINGING) is out of scope and its behaviour is unchanged.

// offlineNote is written into the reason column of the transition audit (end_reason remains network) to tell an ending triggered by presence apart.
const offlineNote = "device_offline"

// switchboardDeviceBase restores the device UUID from the Switchboard connection field (`<deviceUUID>_<RFC3339Nano connection time>`,
// written by Switchboard when it authorizes the client connection).
// When there is no `_` it is returned unchanged (tolerance: it still matches if a bare device id is sent directly in the future).
func switchboardDeviceBase(field string) string {
	f := strings.TrimSpace(field)
	if i := strings.IndexByte(f, '_'); i > 0 {
		return f[:i]
	}
	return f
}

// deviceMatches: whether the device id stored by this service (the raw Device-Id HTTP header) and the Switchboard connection field are the same device.
// Both come from the same device id of the client (HTTP and WS both send the device id), and are compared as UUIDs
// ignoring case (Switchboard only validates with uuid.Parse and does not rewrite, but the UUID string of native iOS is upper case,
// so no bet is made that both sides use the same case).
func deviceMatches(stored, field string) bool {
	st := strings.TrimSpace(stored)
	return st != "" && strings.EqualFold(st, switchboardDeviceBase(field))
}

// offlineEndsCall: whether this device going offline hits the "in-call device" of this 1v1 call (pure decision, no IO).
// For the caller it looks at caller_device_id, for the callee at accepted_device_id (the accepting device; other callee devices going offline have nothing to do with the call).
func offlineEndsCall(c *call.Call, pubkey, deviceField string) bool {
	if c == nil || c.CallType != call.CallTypeOneToOne {
		return false
	}
	if c.State != call.StateAnswered && c.State != call.StateConnected {
		return false
	}
	switch {
	case strings.EqualFold(pubkey, c.CallerPubkey):
		return deviceMatches(c.CallerDeviceID, deviceField)
	case strings.EqualFold(pubkey, c.CalleePubkey):
		return deviceMatches(c.AcceptedDeviceID, deviceField)
	}
	return false
}

// reconnectedIn: whether the Switchboard connections (switchboard:pubkey:<pubkey>) still have **another** connection of this device (reconnected / another connection that is still alive).
// The one identical to the offline connection field does not count: it is a leftover because the SREM of Switchboard OnClose has not run yet / failed,
// not a reconnect. Only the UUID is compared and the connection time is ignored: any other connection of the same device shows that the device is still online.
func reconnectedIn(routes map[string]string, offlineField string) bool {
	off := strings.TrimSpace(offlineField)
	base := switchboardDeviceBase(off)
	for field := range routes {
		if field == off {
			continue
		}
		if strings.EqualFold(switchboardDeviceBase(field), base) {
			return true
		}
	}
	return false
}

// inCallDeviceOffline is the **lock-free pre-check** on receiving a presence: the confirmation timer is set only on a hit.
// Most presence events belong to users who are not in a call, and a primary-key query on the slot returns right away.
func (s *Service) inCallDeviceOffline(ctx *apicontext.ApiContext, pubkey, deviceField string) (string, bool, error) {
	callID, err := s.SlotRepo.CallIDOfUser(ctx, nil, pubkey)
	if errors.Is(err, repo.ErrNotFound) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	c, err := s.CallRepo.Get(ctx, nil, callID)
	if errors.Is(err, repo.ErrNotFound) {
		return callID, false, nil
	}
	if err != nil {
		return callID, false, err
	}
	return callID, offlineEndsCall(c, pubkey, deviceField), nil
}

// EndOnDeviceOffline ends the 1v1 call of a device when the confirmation window has expired and the device has not reconnected.
//
// It goes through exactly the same terminate as other terminal states (conditional transition -> transition record -> release slots -> room deletion task -> Nostr task
// inside the publish window) and addDMEnd (call.end to all devices of both parties), so downstream sees the same as for an ending by webhook / LeaveConfirm.
//
// Idempotency and multiple instances: it re-decides (state / device) after taking the row lock, and Terminate is a conditional update that matches the state exactly,
// so when it runs concurrently with the webhook, the LeaveConfirm timer, the scan or other instances only one side takes effect and the others see the terminal state and return directly.
//
// Transitions: CONNECTED -> ENDED(network); ANSWERED -> FAILED(network). The Nostr record is split by connected_at
// (was connected = ended + duration, otherwise cancelled), on the same basis as the LeaveConfirm ending.
func (s *Service) EndOnDeviceOffline(ctx *apicontext.ApiContext, pubkey, deviceField string) (callID string, ended bool, err error) {
	callID, err = s.SlotRepo.CallIDOfUser(ctx, nil, pubkey)
	if errors.Is(err, repo.ErrNotFound) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	now := s.now()
	var p pending

	tx, err := s.CallRepo.BeginTransaction(ctx)
	if err != nil {
		return callID, false, err
	}
	defer func() { _ = tx.Rollback() }()

	c, err := s.CallRepo.Lock(ctx, tx, callID)
	if errors.Is(err, repo.ErrNotFound) {
		return callID, false, nil
	}
	if err != nil {
		return callID, false, err
	}
	if !offlineEndsCall(c, pubkey, deviceField) {
		return callID, false, nil // already terminal / device changed / no longer the in-call device
	}
	t := termination{to: call.StateEnded, reason: call.ReasonNetwork}
	if c.State == call.StateAnswered {
		t.to = call.StateFailed
	}
	t.source, t.actorPk, t.note = call.SourcePresence, pubkey, offlineNote
	// actor_device_id is varchar(64) and cannot hold the full connection field (UUID + RFC3339Nano, about 67 characters):
	// the audit stores the device UUID, and the full field goes into source_id (text).
	t.actorDv, t.srcID = truncate(switchboardDeviceBase(deviceField), 64), deviceField
	ver, ok, err := s.terminate(ctx, tx, c, t, now)
	if err != nil || !ok {
		return callID, false, err
	}
	addDMEnd(&p, c, t.to, ver, now.UnixMilli(), "")
	if err := tx.Commit(); err != nil {
		return callID, false, err
	}
	s.flush(ctx, &p)
	return callID, true, nil
}

func truncate(v string, n int) string {
	if len(v) <= n {
		return v
	}
	return v[:n]
}

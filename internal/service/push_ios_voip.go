package service

import (
	"strings"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/log"
)

// Always VoIP for iOS incoming calls (moss.PushIOSAlwaysVoip, off by default):
//
// After an iOS app goes to the background / lock screen its process is suspended, but the WS connection is still registered at the gateway (the gateway does not check pong) and Switchboard still lists the connection,
// so "online devices only go through WS" excludes it from the incoming-call VoIP, while the suspended app cannot receive WS frames, and the callee gets no notice at all.
// When the switch is on, online devices that are **known to be iOS** are no longer excluded: the incoming call still gets a VoIP push (not recorded as ws-only) and the cancel is sent as well,
// paired with the incoming call (an incoming-call UI already brought up by CallKit can only be dismissed by a cancel VoIP or by the app itself).
// Android and devices whose platform cannot be determined keep the original behaviour (excluded when online).
//
// Platform decision: first the UA registered for that connection (the user_agent of switchboard:conn:<pubkey>:<field>, the gateway passes through the client
// User-Agent, and both RN and native iOS write OS/ios); if no UA is available, the os field of /queryDevices of the push service is checked.

func (p *PushServer) iosAlwaysVoip() bool { return p.config.Moss.PushIOSAlwaysVoip }

// Skip the cancel for already-awake iOS devices (moss.PushIOSCancelSkipAwake, off by default):
//
// After the PushIOSAlwaysVoip switch is on, an online iOS device is woken by the VoIP on an incoming call, and the app (RN) then pulls the active snapshot and connects to WS;
// when the caller cancels / ringing times out, the WS call.end arrives first and the app ends the CallKit call, and about 0.2s later the cancel VoIP arrives: iOS requires every
// VoIP push to reportNewIncomingCall, so the incoming-call UI flashes again for 1.5-4s (observed). Apple
// (Responding to VoIP Notifications from PushKit): do not cancel the call by push after the initial push, communicate over the established connection.
//
// Deciding "awake": during the ringing of this call that device fetched GET /calls/active (Service.markAwake records callsvc:voip-awake:<callId>).
// It is skipped only for devices that are still online now: for a device whose WS is already disconnected (not in the Switchboard connections) the cancel is sent as usual, because then the cancel is the only way to end it.
// Devices that never fetched the snapshot (native 1.9.x, JS not yet started) get it as usual, the same as the existing behaviour.

func (p *PushServer) cancelSkipAwake() bool {
	return p.config.Moss.PushIOSAlwaysVoip && p.config.Moss.PushIOSCancelSkipAwake
}

// voipAwakeMember is a member of callsvc:voip-awake:<callId>: "<pubkey lower case>|<bare device ID lower case>".
func voipAwakeMember(pubkey, device string) string {
	return strings.ToLower(strings.TrimSpace(pubkey)) + "|" + deviceUUID(device)
}

// dropAwake removes the devices that are already awake in this call from ios (recipient -> online iOS devices), so that they are excluded by being online just like Android.
// It deletes only within the set of the pubkey in the mark itself: ios[pk] comes from the Switchboard connections of pk (switchboard:conn:<pk>:<field>), and a device that does not belong to pk
// is not in the set and cannot be deleted, which is exactly the check "the device belongs to this pubkey". Members with a bad format are ignored.
// Returns the number of devices removed. When no record can be found nothing is removed (the cancel is sent as usual, the existing behaviour).
func (p *PushServer) dropAwake(logger *log.ContextLogger, callID string, ios map[string]map[string]bool) int {
	if !p.cancelSkipAwake() || p.rung == nil || len(ios) == 0 {
		return 0
	}
	ids, err := p.rung.Awake(callID)
	if err != nil {
		logger.Warnf("[Push] ring cancel awake lookup failed, push online iOS devices as before: %s", log.SafeErr(err))
		return 0
	}
	byPK := make(map[string]map[string]bool, len(ios))
	for pk, set := range ios {
		byPK[strings.ToLower(pk)] = set
	}
	n := 0
	for _, m := range ids {
		pk, id, ok := strings.Cut(strings.ToLower(strings.TrimSpace(m)), "|")
		if !ok || pk == "" || id == "" {
			continue
		}
		if set := byPK[pk]; set[id] {
			delete(set, id)
			n++
		}
	}
	return n
}

// iosAmong picks the devices that are known to be iOS out of the online devices of each recipient (bare device IDs, lower case).
// It returns recipient -> set of iOS devices, and the number of devices whose platform cannot be determined (they are excluded by the original behaviour).
func (p *PushServer) iosAmong(ctx *apicontext.ApiContext, logger *log.ContextLogger, online map[string][]string) (map[string]map[string]bool, int) {
	ios := make(map[string]map[string]bool, len(online))
	pending := make(map[string]map[string]bool, len(online)) // recipient -> devices whose platform is not yet determined
	for pk, ids := range online {
		set := make(map[string]bool, len(ids))
		for _, id := range ids {
			set[strings.ToLower(id)] = true
		}
		pending[pk] = set
		ios[pk] = map[string]bool{}
	}

	if p.uas != nil {
		for pk, set := range pending {
			for field, ua := range p.uas.DeviceUserAgents(pk) {
				id := deviceUUID(field)
				if !set[id] {
					continue
				}
				switch osOfUA(ua) {
				case "":
					continue // no OS in the UA, left to /queryDevices
				case "ios":
					ios[pk][id] = true
				}
				delete(set, id)
			}
		}
	}

	var rest []string
	for pk, set := range pending {
		if len(set) > 0 {
			rest = append(rest, pk)
		}
	}
	if len(rest) > 0 && p.devices != nil && p.devices.queryDevicesEnabled() {
		devs, err := p.devices.QueryDevices(ctx, rest)
		if err != nil {
			logger.Warnf("[Push] iosAlwaysVoip queryDevices failed, devices without UA keep online exclusion: %s", log.SafeErr(err))
		} else {
			for _, pk := range rest {
				list, ok := devs[pk]
				if !ok {
					list = devs[strings.ToLower(pk)] // the push service uses the lower-case pubkey as the key
				}
				for _, dv := range list {
					id := strings.ToLower(strings.TrimSpace(dv.DeviceID))
					os := strings.ToLower(strings.TrimSpace(dv.OS))
					if id == "" || os == "" || !pending[pk][id] {
						continue
					}
					if os == "ios" {
						ios[pk][id] = true
					}
					delete(pending[pk], id)
				}
			}
		}
	}

	unknown := 0
	for _, set := range pending {
		unknown += len(set)
	}
	return ios, unknown
}

// withoutDevices returns the devices of ids that are not in drop (keeping the order).
func withoutDevices(ids []string, drop map[string]bool) []string {
	if len(drop) == 0 {
		return ids
	}
	out := make([]string, 0, len(ids))
	for _, id := range ids {
		if !drop[strings.ToLower(id)] {
			out = append(out, id)
		}
	}
	return out
}

func countDevices(m map[string]map[string]bool) int {
	n := 0
	for _, set := range m {
		n += len(set)
	}
	return n
}

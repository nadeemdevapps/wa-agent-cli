package meowcaller

import (
	"context"
	"fmt"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
)

// resolvePeerDevices returns the peer's device AD JIDs in LID form.
//
// GetUserDevices keyed by LID can return an empty list even for an active
// account (observed with WhatsApp Business numbers: messages work, the
// <devices> usync answer for the @lid user carries no device-list, while
// the same query keyed by the phone JID returns the devices). A stale
// cached LID mapping produces the same symptom. So when the LID query is
// empty and a phone JID is known, refresh the mapping via usync
// (GetUserInfo), retry with the fresh LID, and finally fall back to the
// phone-JID device list converted to LID form (device IDs are shared
// between the PN and LID namespaces).
func resolvePeerDevices(ctx context.Context, cli *whatsmeow.Client, peerLID types.JID, target string) (types.JID, []types.JID, error) {
	devices, err := cli.GetUserDevices(ctx, []types.JID{peerLID})
	if err != nil {
		return peerLID, nil, fmt.Errorf("device discovery: %w", err)
	}
	if len(callableDevices(devices)) > 0 {
		return peerLID, callableDevices(devices), nil
	}

	peerPN, err := peerPhoneJID(ctx, cli, peerLID, target)
	if err != nil || peerPN.IsEmpty() {
		return peerLID, nil, nil
	}

	// Refresh LID mapping + device list from the server; the cached
	// mapping may be stale.
	if info, err := cli.GetUserInfo(ctx, []types.JID{peerPN}); err == nil {
		for _, ui := range info {
			if !ui.LID.IsEmpty() && ui.LID != peerLID {
				peerLID = ui.LID
				if devices, err = cli.GetUserDevices(ctx, []types.JID{peerLID}); err == nil && len(callableDevices(devices)) > 0 {
					return peerLID, callableDevices(devices), nil
				}
			}
			if len(ui.Devices) > 0 {
				return peerLID, callableDevices(ui.Devices), nil
			}
		}
	}

	devices, err = cli.GetUserDevices(ctx, []types.JID{peerPN})
	if err != nil {
		return peerLID, nil, fmt.Errorf("device discovery: %w", err)
	}
	return peerLID, callableDevices(devices), nil
}

// peerPhoneJID returns the peer's phone-number JID: from the dial target
// when it was given as a number/phone JID, otherwise from the LID store.
func peerPhoneJID(ctx context.Context, cli *whatsmeow.Client, peerLID types.JID, target string) (types.JID, error) {
	if jid, err := parseCallTarget(target); err == nil && jid.Server == types.DefaultUserServer {
		return jid, nil
	}
	return cli.Store.LIDs.GetPNForLID(ctx, peerLID)
}

// devicesToLIDForm rewrites phone-namespace device AD JIDs to the peer's
// LID namespace, preserving device IDs (and the hosted variant).
func devicesToLIDForm(devices []types.JID, peerLID types.JID) []types.JID {
	out := make([]types.JID, 0, len(devices))
	for _, dev := range devices {
		switch dev.Server {
		case types.HiddenUserServer, types.HostedLIDServer:
			out = append(out, dev)
		case types.DefaultUserServer:
			out = append(out, types.JID{User: peerLID.User, Device: dev.Device, Server: types.HiddenUserServer})
		case types.HostedServer:
			out = append(out, types.JID{User: peerLID.User, Device: dev.Device, Server: types.HostedLIDServer})
		}
	}
	return out
}

// callableDevices drops hosted (capi/coexistence) companion devices from a
// call offer destination and keeps the remaining devices in the namespace
// the server returned them in. A hosted device in <destination> can answer
// reason="uncallable" and silence the whole offer (peer gets only a
// missed-call log, never rings, never preaccepts), and rewriting PN device
// JIDs to LID form makes the per-device Signal <enc> undecryptable on the
// phone, which also suppresses ringing.
func callableDevices(devices []types.JID) []types.JID {
	out := make([]types.JID, 0, len(devices))
	for _, dev := range devices {
		if dev.Server == types.HostedServer || dev.Server == types.HostedLIDServer {
			continue
		}
		out = append(out, dev)
	}
	return out
}

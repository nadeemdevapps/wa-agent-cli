package meowcaller

import (
	"testing"

	"go.mau.fi/whatsmeow/types"
)

func TestDevicesToLIDForm(t *testing.T) {
	peerLID := types.NewJID("185530306289668", types.HiddenUserServer)
	in := []types.JID{
		{User: "15551234567", Device: 0, Server: types.DefaultUserServer},
		{User: "15551234567", Device: 12, Server: types.DefaultUserServer},
		{User: "15551234567", Device: 99, Server: types.HostedServer},
		{User: "185530306289668", Device: 3, Server: types.HiddenUserServer},
		{User: "120363000000000", Server: types.GroupServer},
	}
	got := devicesToLIDForm(in, peerLID)
	want := []types.JID{
		{User: "185530306289668", Device: 0, Server: types.HiddenUserServer},
		{User: "185530306289668", Device: 12, Server: types.HiddenUserServer},
		{User: "185530306289668", Device: 99, Server: types.HostedLIDServer},
		{User: "185530306289668", Device: 3, Server: types.HiddenUserServer},
	}
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("device %d: got %v, want %v", i, got[i], want[i])
		}
	}
}

func TestCallableDevicesDropsHostedKeepsNamespace(t *testing.T) {
	in := []types.JID{
		{User: "15551234567", Device: 0, Server: types.DefaultUserServer},
		{User: "15551234567", Device: 99, Server: types.HostedServer},
		{User: "185530306289668", Device: 3, Server: types.HostedLIDServer},
		{User: "15551234567", Device: 12, Server: types.DefaultUserServer},
	}
	got := callableDevices(in)
	if len(got) != 2 || got[0].Device != 0 || got[1].Device != 12 || got[0].Server != types.DefaultUserServer {
		t.Fatalf("got %v", got)
	}
}

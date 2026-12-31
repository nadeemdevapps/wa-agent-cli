package main

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/openclaw/wacli/internal/meowcaller"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
)

// fakeCall is a scripted callHandle: it never answers or ends on its
// own, so the loop's ring timer / interrupt drives the outcome, and
// Hangup records the call and delivers the end stanza.
type fakeCall struct {
	id      string
	mu      sync.Mutex
	phase   meowcaller.CallPhase
	onEnd   func(string)
	hangups int
	// endOnHangup delivers OnEnd from Hangup, like the peer's terminate
	// stanza arriving after ours. When false, the grace period expires.
	endOnHangup bool
}

func (f *fakeCall) ID() string                               { return f.id }
func (f *fakeCall) State() meowcaller.CallPhase              { return f.phase }
func (f *fakeCall) OnStateChange(func(meowcaller.CallPhase)) {}
func (f *fakeCall) OnPeerAccept(func())                      {}
func (f *fakeCall) OnEnd(fn func(string))                    { f.mu.Lock(); f.onEnd = fn; f.mu.Unlock() }
func (f *fakeCall) Hangup() error {
	f.mu.Lock()
	f.hangups++
	fn := f.onEnd
	f.mu.Unlock()
	if f.endOnHangup && fn != nil {
		fn("")
	}
	return nil
}

func TestRunCallLoopCountProgressAndOutcomes(t *testing.T) {
	var mu sync.Mutex
	var events []callEvent
	placed := 0
	place := func(context.Context) (callHandle, error) {
		placed++
		return &fakeCall{id: "c", phase: meowcaller.CallPhaseCalling, endOnHangup: true}, nil
	}
	opts := callLoopOptions{count: 3, ringFor: 20 * time.Millisecond, interval: time.Millisecond, hangupOnAnswer: true}
	completed, err := runCallLoop(context.Background(), place, opts, func(ev callEvent) {
		mu.Lock()
		events = append(events, ev)
		mu.Unlock()
	})
	if err != nil {
		t.Fatalf("runCallLoop: %v", err)
	}
	if completed != 3 || placed != 3 {
		t.Fatalf("completed=%d placed=%d, want 3/3", completed, placed)
	}
	var ended []callEvent
	for _, ev := range events {
		if ev.event == "ended" {
			ended = append(ended, ev)
		}
	}
	if len(ended) != 3 {
		t.Fatalf("ended events = %d, want 3 (%v)", len(ended), events)
	}
	for i, ev := range ended {
		if ev.index != i+1 || ev.total != 3 || ev.outcome != "timeout" || ev.completed != i+1 {
			t.Errorf("ended[%d] = %+v, want index %d/3 outcome timeout completed %d", i, ev, i+1, i+1)
		}
	}
}

func TestRunCallLoopInterruptHangsUpAndStops(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	fake := &fakeCall{id: "c", phase: meowcaller.CallPhaseRinging, endOnHangup: true}
	placed := 0
	place := func(context.Context) (callHandle, error) {
		placed++
		go func() {
			time.Sleep(30 * time.Millisecond)
			cancel()
		}()
		return fake, nil
	}
	var events []callEvent
	opts := callLoopOptions{count: 5, ringFor: time.Hour, interval: time.Millisecond, hangupOnAnswer: true}
	completed, err := runCallLoop(ctx, place, opts, func(ev callEvent) { events = append(events, ev) })
	if err != nil {
		t.Fatalf("runCallLoop: %v", err)
	}
	if completed != 1 || placed != 1 {
		t.Fatalf("completed=%d placed=%d, want 1/1 (loop must stop)", completed, placed)
	}
	if fake.hangups != 1 {
		t.Fatalf("hangups = %d, want 1", fake.hangups)
	}
	last := events[len(events)-1]
	if last.event != "interrupted" || last.completed != 1 || last.total != 5 {
		t.Fatalf("last event = %+v, want interrupted 1/5", last)
	}
}

func TestRunCallLoopPlaceFailureReportsCompleted(t *testing.T) {
	placed := 0
	place := func(context.Context) (callHandle, error) {
		placed++
		if placed == 2 {
			return nil, errors.New("boom")
		}
		return &fakeCall{id: "c", phase: meowcaller.CallPhaseCalling, endOnHangup: true}, nil
	}
	opts := callLoopOptions{count: 3, ringFor: 10 * time.Millisecond, hangupOnAnswer: true}
	completed, err := runCallLoop(context.Background(), place, opts, func(callEvent) {})
	if err == nil || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("err = %v, want boom", err)
	}
	if completed != 1 {
		t.Fatalf("completed = %d, want 1", completed)
	}
}

func TestValidateCallDelegateRequest(t *testing.T) {
	svc := &callService{
		own: func() []types.JID {
			return []types.JID{{User: "15550001111", Server: types.DefaultUserServer}}
		},
		slot: make(chan struct{}, 1),
	}
	good := sendDelegateRequest{
		Version: sendDelegateVersion, Kind: callKind, To: "15550002222",
		RingSeconds: 6, CallCount: 3, CallIntervalMS: 1000,
	}
	toJID, opts, err := svc.validateCallDelegateRequest(good)
	if err != nil {
		t.Fatalf("valid request rejected: %v", err)
	}
	if toJID.User != "15550002222" || opts.count != 3 || opts.ringFor != 6*time.Second || !opts.hangupOnAnswer {
		t.Fatalf("parsed = %s %+v", toJID, opts)
	}
	for name, mutate := range map[string]func(*sendDelegateRequest){
		"version":    func(r *sendDelegateRequest) { r.Version = 99 },
		"ring zero":  func(r *sendDelegateRequest) { r.RingSeconds = 0 },
		"ring big":   func(r *sendDelegateRequest) { r.RingSeconds = maxRingSeconds + 1 },
		"count big":  func(r *sendDelegateRequest) { r.CallCount = maxCallCount + 1 },
		"count neg":  func(r *sendDelegateRequest) { r.CallCount = -1 },
		"interval":   func(r *sendDelegateRequest) { r.CallIntervalMS = int64(maxCallInterval/time.Millisecond) + 1 },
		"group":      func(r *sendDelegateRequest) { r.To = "123@g.us" },
		"self":       func(r *sendDelegateRequest) { r.To = "15550001111" },
		"not number": func(r *sendDelegateRequest) { r.To = "abc@s.whatsapp.net" },
	} {
		req := good
		mutate(&req)
		if _, _, err := svc.validateCallDelegateRequest(req); err == nil {
			t.Errorf("%s: accepted, want error", name)
		}
	}
}

// fakeCallService builds a callService whose place returns scripted
// fake calls, for delegation round-trip tests without WhatsApp.
func fakeCallService() *callService {
	return &callService{
		place: func(context.Context, string) (callHandle, error) {
			return &fakeCall{id: "fake1", phase: meowcaller.CallPhaseCalling, endOnHangup: true}, nil
		},
		own:       func() []types.JID { return nil },
		connected: func() bool { return true },
		slot:      make(chan struct{}, 1),
	}
}

func TestDelegateCallStreamingRoundTrip(t *testing.T) {
	dir := t.TempDir()
	stop, err := startSendDelegateServerForStoreWithCalls(context.Background(), dir, sendSpacing{},
		func(context.Context, sendDelegateRequest) (sendDelegateResponse, error) {
			return sendDelegateResponse{OK: true}, nil
		}, fakeCallService())
	if err != nil {
		t.Fatal(err)
	}
	defer stop()

	flags := &rootFlags{storeDir: dir, timeout: 10 * time.Second}
	hangup := true
	var events []callEvent
	completed, err := delegateCall(context.Background(), flags, sendDelegateRequest{
		To: "15550002222", RingSeconds: 1, HangupOnAnswer: &hangup,
		CallCount: 2, CallIntervalMS: 1,
	}, func(ev callEvent) { events = append(events, ev) })
	// RingSeconds minimum is 1s, so two calls take ~2s of ring time.
	if err != nil {
		t.Fatalf("delegateCall: %v", err)
	}
	if completed != 2 {
		t.Fatalf("completed = %d, want 2", completed)
	}
	calling, ended := 0, 0
	for _, ev := range events {
		switch ev.event {
		case "calling":
			calling++
		case "ended":
			ended++
			if ev.outcome != "timeout" {
				t.Errorf("ended outcome = %q, want timeout", ev.outcome)
			}
		}
	}
	if calling != 2 || ended != 2 {
		t.Fatalf("calling=%d ended=%d, want 2/2 (events %v)", calling, ended, events)
	}
}

func TestDelegateCallOldDaemonHint(t *testing.T) {
	dir := t.TempDir()
	// An old daemon has no call kind: it queues the request as a send
	// and answers once with "unsupported send kind".
	stop, err := startSendDelegateServerForStore(context.Background(), dir, sendSpacing{},
		func(_ context.Context, req sendDelegateRequest) (sendDelegateResponse, error) {
			return sendDelegateResponse{}, errors.New(`unsupported send kind "call"`)
		})
	if err != nil {
		t.Fatal(err)
	}
	defer stop()

	flags := &rootFlags{storeDir: dir, timeout: 10 * time.Second}
	_, err = delegateCall(context.Background(), flags, sendDelegateRequest{
		To: "15550002222", RingSeconds: 6, CallCount: 1,
	}, func(callEvent) {})
	if err == nil || !strings.Contains(err.Error(), "restart sync") {
		t.Fatalf("err = %v, want restart-sync hint", err)
	}
}

func TestDelegateCallNilService(t *testing.T) {
	dir := t.TempDir()
	stop, err := startSendDelegateServerForStore(context.Background(), dir, sendSpacing{},
		func(context.Context, sendDelegateRequest) (sendDelegateResponse, error) {
			return sendDelegateResponse{OK: true}, nil
		})
	if err != nil {
		t.Fatal(err)
	}
	defer stop()

	flags := &rootFlags{storeDir: dir, timeout: 10 * time.Second}
	_, err = delegateCall(context.Background(), flags, sendDelegateRequest{
		To: "15550002222", RingSeconds: 6, CallCount: 1,
	}, func(callEvent) {})
	if err == nil || !strings.Contains(err.Error(), "unavailable") {
		t.Fatalf("err = %v, want unavailable", err)
	}
}

// A ringing delegated call must not block delegated sends: they run on
// separate slots in the sync process.
func TestDelegatedCallDoesNotBlockSends(t *testing.T) {
	dir := t.TempDir()
	release := make(chan struct{})
	svc := fakeCallService()
	svc.place = func(context.Context, string) (callHandle, error) {
		// Ring until the test releases: no answer, no end.
		go func() { <-release }()
		return &fakeCall{id: "fake1", phase: meowcaller.CallPhaseRinging}, nil
	}
	stop, err := startSendDelegateServerForStoreWithCalls(context.Background(), dir, sendSpacing{},
		func(context.Context, sendDelegateRequest) (sendDelegateResponse, error) {
			return sendDelegateResponse{OK: true, Sent: true, ID: "m1"}, nil
		}, svc)
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	defer close(release)

	flags := &rootFlags{storeDir: dir, timeout: 10 * time.Second}
	callCtx, cancelCall := context.WithCancel(context.Background())
	callDone := make(chan error, 1)
	go func() {
		_, err := delegateCall(callCtx, flags, sendDelegateRequest{
			To: "15550002222", RingSeconds: 300, CallCount: 1,
		}, func(callEvent) {})
		callDone <- err
	}()
	// Give the call a moment to start ringing, then send.
	time.Sleep(100 * time.Millisecond)
	sendCtx, cancelSend := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancelSend()
	resp, err := delegateSend(sendCtx, flags, sendDelegateRequest{Kind: "text", To: "15550002222", Message: "hi"})
	if err != nil {
		t.Fatalf("send during ringing call: %v", err)
	}
	if !resp.Sent {
		t.Fatalf("send resp = %+v, want sent", resp)
	}
	// Cancelling the caller hangs up and ends the delegation promptly,
	// even though the ring timer is 300s.
	cancelCall()
	select {
	case err := <-callDone:
		if err != nil {
			t.Fatalf("delegateCall after cancel: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("delegateCall did not return after caller cancel")
	}
}

// installSyncCallService's core: the meowcaller hook installs on an
// unconnected whatsmeow client and the service reports disconnected
// until sync connects.
func TestCallServiceFromUnconnectedClient(t *testing.T) {
	wa := whatsmeow.NewClient(&store.Device{}, waLog.Noop)
	caller := meowcaller.NewClient(wa, meowcaller.WithOfferGate(func(meowcaller.IncomingOffer) bool { return false }))
	if err := caller.HookError(); err != nil {
		t.Fatalf("hook: %v", err)
	}
	svc := newCallService(caller, wa)
	if svc.connected() {
		t.Fatal("unconnected client reported connected")
	}
}

func TestRunCallLoopStopsOnReplyDuringCall(t *testing.T) {
	replyCh := make(chan struct{})
	fake := &fakeCall{id: "c", phase: meowcaller.CallPhaseRinging, endOnHangup: true}
	placed := 0
	place := func(context.Context) (callHandle, error) {
		placed++
		go func() {
			time.Sleep(30 * time.Millisecond)
			close(replyCh)
		}()
		return fake, nil
	}
	var events []callEvent
	opts := callLoopOptions{count: 5, ringFor: time.Hour, interval: time.Millisecond, hangupOnAnswer: true, stopOnReply: true, replyCh: replyCh}
	completed, err := runCallLoop(context.Background(), place, opts, func(ev callEvent) { events = append(events, ev) })
	if err != nil {
		t.Fatalf("runCallLoop: %v", err)
	}
	if completed != 1 || placed != 1 {
		t.Fatalf("completed=%d placed=%d, want 1/1 (reply must stop the loop)", completed, placed)
	}
	if fake.hangups != 1 {
		t.Fatalf("hangups = %d, want 1 (current call hung up on reply)", fake.hangups)
	}
	var ended, stopped *callEvent
	for i := range events {
		switch events[i].event {
		case "ended":
			ended = &events[i]
		case "stopped":
			stopped = &events[i]
		}
	}
	if ended == nil || ended.outcome != "reply_received" {
		t.Fatalf("ended = %+v, want outcome reply_received", ended)
	}
	if stopped == nil || stopped.completed != 1 || stopped.total != 5 || stopped.reason != "reply_received" {
		t.Fatalf("stopped = %+v, want stopped 1/5 reply_received", stopped)
	}
}

func TestRunCallLoopStopsOnReplyBeforeFirstCall(t *testing.T) {
	replyCh := make(chan struct{})
	close(replyCh)
	placed := 0
	place := func(context.Context) (callHandle, error) {
		placed++
		return &fakeCall{id: "c", endOnHangup: true}, nil
	}
	var events []callEvent
	opts := callLoopOptions{count: 5, ringFor: time.Second, hangupOnAnswer: true, stopOnReply: true, replyCh: replyCh}
	completed, err := runCallLoop(context.Background(), place, opts, func(ev callEvent) { events = append(events, ev) })
	if err != nil {
		t.Fatalf("runCallLoop: %v", err)
	}
	if completed != 0 || placed != 0 {
		t.Fatalf("completed=%d placed=%d, want 0/0 (no ring after reply)", completed, placed)
	}
	if len(events) != 1 || events[0].event != "stopped" {
		t.Fatalf("events = %+v, want one stopped event", events)
	}
}

func TestRunCallLoopStopsOnReplyDuringInterval(t *testing.T) {
	replyCh := make(chan struct{})
	placed := 0
	place := func(context.Context) (callHandle, error) {
		placed++
		go func() {
			time.Sleep(30 * time.Millisecond)
			close(replyCh)
		}()
		return &fakeCall{id: "c", phase: meowcaller.CallPhaseCalling, endOnHangup: true}, nil
	}
	var events []callEvent
	opts := callLoopOptions{count: 5, ringFor: 10 * time.Millisecond, interval: time.Hour, hangupOnAnswer: true, stopOnReply: true, replyCh: replyCh}
	completed, err := runCallLoop(context.Background(), place, opts, func(ev callEvent) { events = append(events, ev) })
	if err != nil {
		t.Fatalf("runCallLoop: %v", err)
	}
	if completed != 1 || placed != 1 {
		t.Fatalf("completed=%d placed=%d, want 1/1 (reply in interval stops loop)", completed, placed)
	}
	last := events[len(events)-1]
	if last.event != "stopped" || last.completed != 1 {
		t.Fatalf("last event = %+v, want stopped completed=1", last)
	}
}

func TestIsPeerReply(t *testing.T) {
	peer := types.NewJID("15551234567", types.DefaultUserServer)
	peerLID := types.NewJID("123456789012345", types.HiddenUserServer)
	other := types.NewJID("15557654321", types.DefaultUserServer)
	ids := map[types.JID]bool{peer: true, peerLID: true}
	armedAt := time.Now()
	mk := func(sender, chat types.JID, fromMe bool, ts time.Time) *events.Message {
		return &events.Message{Info: types.MessageInfo{
			MessageSource: types.MessageSource{Sender: sender, Chat: chat, IsFromMe: fromMe},
			Timestamp:     ts,
		}}
	}
	cases := []struct {
		name string
		evt  any
		want bool
	}{
		{"peer phone", mk(peer, peer, false, armedAt), true},
		{"peer lid", mk(peerLID, peerLID, false, armedAt), true},
		{"peer device part", mk(types.JID{User: peer.User, Device: 3, Server: peer.Server}, peer, false, armedAt), true},
		{"own message", mk(peer, peer, true, armedAt), false},
		{"other person", mk(other, other, false, armedAt), false},
		{"old backlog", mk(peer, peer, false, armedAt.Add(-time.Hour)), false},
		{"not a message", &events.Receipt{}, false},
	}
	for _, tc := range cases {
		if got := isPeerReply(ids, armedAt, tc.evt); got != tc.want {
			t.Errorf("%s: isPeerReply = %v, want %v", tc.name, got, tc.want)
		}
	}
}

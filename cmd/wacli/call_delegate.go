package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/openclaw/wacli/internal/app"
	"github.com/openclaw/wacli/internal/delegate"
	"github.com/openclaw/wacli/internal/meowcaller"
	"github.com/openclaw/wacli/internal/wa"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

// Delegated voice calls: when `sync --follow` owns the store lock, the
// sync process also owns the single WhatsApp connection, so `wacli call`
// delegates to it over the same local socket as sends (kind "call").
// Unlike sends, a call reply is a stream: one JSON response per call
// event (calling/state/peer_accept/hangup/ended/interrupted), then one
// final response with Done set. Calls run on their own slot in the sync
// process, so ringing never blocks message sends and sends never delay
// a ring. Closing the connection (Ctrl+C in the caller) cancels the
// request: the current call is hung up and the loop stops.

const (
	callKind = "call"
	// maxCallCount caps --count so a typo cannot ring a phone all day
	// (and repeated missed calls raise ban risk; see docs/call.md).
	maxCallCount = 100
	// maxCallInterval caps the pause between calls in a --count loop.
	maxCallInterval = 60 * time.Second
)

// callHandle is the part of a live meowcaller call the loop drives; tests
// substitute a fake.
type callHandle interface {
	ID() string
	State() meowcaller.CallPhase
	OnStateChange(func(meowcaller.CallPhase))
	OnPeerAccept(func())
	OnEnd(func(string))
	Hangup() error
}

// callService places delegated calls from inside the sync process. The
// meowcaller client must be constructed before whatsmeow connects (its
// <ack>/<call> interception has to be in place before the receive loop),
// so sync installs it up front; see installSyncCallService.
type callService struct {
	place     func(ctx context.Context, target string) (callHandle, error)
	own       func() []types.JID
	connected func() bool
	// watchReply arms the stop-on-reply watcher for one target; the
	// returned channel closes when the peer sends any message.
	watchReply func(target types.JID) (<-chan struct{}, func())
	slot       chan struct{}
}

func newCallService(caller *meowcaller.Client, rawWA *whatsmeow.Client) *callService {
	return &callService{
		place: func(ctx context.Context, target string) (callHandle, error) {
			return caller.Call(ctx, target)
		},
		own: func() []types.JID {
			return []types.JID{rawWA.Store.GetJID(), rawWA.Store.GetLID()}
		},
		connected: rawWA.IsConnected,
		watchReply: func(target types.JID) (<-chan struct{}, func()) {
			return watchPeerReply(rawWA, target)
		},
		slot: make(chan struct{}, 1),
	}
}

// installSyncCallService hooks the vendored meowcaller stack into the
// sync process's whatsmeow client before it connects. Inbound offers are
// never engaged (offer gate closed): sync keeps recording call history
// from whatsmeow events exactly as before, and only outbound delegated
// calls use the stack. A failure here must not break sync; the caller
// logs a warning and call delegation stays unavailable.
func installSyncCallService(a *app.App) (*callService, error) {
	rawWA, err := a.WhatsmeowClient()
	if err != nil {
		return nil, err
	}
	caller := meowcaller.NewClient(rawWA, meowcaller.WithOfferGate(func(meowcaller.IncomingOffer) bool {
		return false
	}))
	if err := caller.HookError(); err != nil {
		return nil, fmt.Errorf("voice calling unavailable: %w", err)
	}
	return newCallService(caller, rawWA), nil
}

// validateCallDelegateRequest checks a delegated call request on the
// daemon side (never trust the socket client) and returns the parsed
// target and loop options.
func (s *callService) validateCallDelegateRequest(req sendDelegateRequest) (types.JID, callLoopOptions, error) {
	if req.Version != sendDelegateVersion {
		return types.EmptyJID, callLoopOptions{}, fmt.Errorf("unsupported send delegate version %d", req.Version)
	}
	if req.RingSeconds <= 0 || req.RingSeconds > maxRingSeconds {
		return types.EmptyJID, callLoopOptions{}, fmt.Errorf("--ring-seconds must be between 1 and %d", maxRingSeconds)
	}
	count := req.CallCount
	if count == 0 {
		count = 1
	}
	if count < 0 || count > maxCallCount {
		return types.EmptyJID, callLoopOptions{}, fmt.Errorf("--count must be between 1 and %d", maxCallCount)
	}
	interval := millisDuration(req.CallIntervalMS, 0)
	if req.CallIntervalMS < 0 || interval > maxCallInterval {
		return types.EmptyJID, callLoopOptions{}, fmt.Errorf("--interval must be between 0 and %s", maxCallInterval)
	}
	toJID, err := wa.ParseUserOrJID(req.To)
	if err != nil {
		return types.EmptyJID, callLoopOptions{}, err
	}
	if err := validateCallTarget(toJID, req.To); err != nil {
		return types.EmptyJID, callLoopOptions{}, err
	}
	if s != nil && s.own != nil && isSelfCallTarget(toJID, s.own()...) {
		return types.EmptyJID, callLoopOptions{}, fmt.Errorf("call target %q is your own number", req.To)
	}
	hangupOnAnswer := true
	if req.HangupOnAnswer != nil {
		hangupOnAnswer = *req.HangupOnAnswer
	}
	stopOnReply := true
	if req.StopOnReply != nil {
		stopOnReply = *req.StopOnReply
	}
	return toJID, callLoopOptions{
		count:          count,
		ringFor:        time.Duration(req.RingSeconds) * time.Second,
		interval:       interval,
		hangupOnAnswer: hangupOnAnswer,
		stopOnReply:    stopOnReply,
	}, nil
}

// serveCall runs one delegated call request, streaming events to conn and
// ending with a Done response. A nil service means the voice hook did
// not install in this sync process.
func (s *callService) serveCall(ctx context.Context, conn net.Conn, req sendDelegateRequest) {
	enc := json.NewEncoder(conn)
	fail := func(completed int, err error) {
		_ = enc.Encode(sendDelegateResponse{OK: false, Done: true, Error: err.Error(), Completed: completed, Total: req.CallCount})
	}
	if s == nil {
		fail(0, errors.New("voice calling is unavailable in the running sync process; restart sync after upgrading"))
		return
	}
	toJID, opts, err := s.validateCallDelegateRequest(req)
	if err != nil {
		fail(0, err)
		return
	}
	if s.connected != nil && !s.connected() {
		fail(0, errors.New("sync is not connected to WhatsApp right now; try again once it reconnects"))
		return
	}
	if opts.stopOnReply && s.watchReply != nil {
		// Arm before queueing: a reply that lands while this loop waits
		// for the slot still stops it before the first ring.
		replyCh, stopWatching := s.watchReply(toJID)
		defer stopWatching()
		opts.replyCh = replyCh
	}
	// One call loop at a time. Queueing shares the caller's deadline, so
	// a request still queued when its caller gives up is refused rather
	// than ringing late.
	select {
	case <-ctx.Done():
		fail(0, errors.New("call request expired in the queue before dispatch; no call was placed"))
		return
	case s.slot <- struct{}{}:
		defer func() { <-s.slot }()
	}
	if ctx.Err() != nil {
		fail(0, errors.New("call request expired in the queue before dispatch; no call was placed"))
		return
	}
	emit := func(ev callEvent) {
		_ = enc.Encode(sendDelegateResponse{
			OK: true, Event: ev.event, To: toJID.String(), CallID: ev.callID,
			Index: ev.index, Total: ev.total, State: ev.state,
			Outcome: ev.outcome, Reason: ev.reason, Completed: ev.completed,
		})
	}
	completed, err := runCallLoop(ctx, func(ctx context.Context) (callHandle, error) {
		return s.place(ctx, toJID.String())
	}, opts, emit)
	if err != nil {
		fail(completed, err)
		return
	}
	_ = enc.Encode(sendDelegateResponse{OK: true, Done: true, Event: "summary", To: toJID.String(), Completed: completed, Total: opts.count})
}

// delegateCall sends one call request to the running sync process and
// streams its events to emit until the final Done response. It returns
// how many calls completed. Cancelling ctx (Ctrl+C, --timeout) closes
// the connection, which makes the sync process hang up and stop.
func delegateCall(ctx context.Context, flags *rootFlags, req sendDelegateRequest, emit func(callEvent)) (int, error) {
	req.Version = sendDelegateVersion
	req.Kind = callKind
	storeDir, err := resolveStoreDir(flags)
	if err != nil {
		return 0, err
	}
	conn, err := delegate.Dial(ctx, storeDir)
	if err != nil {
		return 0, fmt.Errorf("%w: %v", errSendDelegateUnavailable, err)
	}
	defer conn.Close()
	stopCancel := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stopCancel()

	deadline := time.Now().Add(commandTimeout(flags))
	if parentDeadline, ok := ctx.Deadline(); ok {
		deadline = parentDeadline
	}
	req.TimeoutMS = durationMillis(time.Until(deadline))
	req.DeadlineUnixMS = deadline.UnixMilli()
	_ = conn.SetDeadline(deadline.Add(sendDelegateResponseGrace))
	if err := json.NewEncoder(conn).Encode(req); err != nil {
		return 0, err
	}
	dec := json.NewDecoder(conn)
	completed := 0
	for {
		var resp sendDelegateResponse
		if err := dec.Decode(&resp); err != nil {
			if ctx.Err() != nil {
				// Caller interrupted or timed out; the sync process
				// hangs up on disconnect. Report what completed.
				return completed, nil
			}
			var netErr net.Error
			if errors.As(err, &netErr) && netErr.Timeout() {
				return completed, fmt.Errorf("no reply from the running sync process before the timeout; a call may still be ringing, so check before retrying: %w", err)
			}
			return completed, fmt.Errorf("sync process closed the call delegation stream after %d completed call(s): %w", completed, err)
		}
		if resp.Completed > completed {
			completed = resp.Completed
		}
		if resp.Done {
			if !resp.OK {
				if strings.Contains(resp.Error, "unsupported send kind") {
					return completed, fmt.Errorf("the running sync process does not support delegated calls; restart sync with this build first (%s)", resp.Error)
				}
				return completed, errors.New(resp.Error)
			}
			return resp.Completed, nil
		}
		if resp.Event != "" {
			emit(callEvent{
				event: resp.Event, index: resp.Index, total: resp.Total,
				callID: resp.CallID, state: resp.State, outcome: resp.Outcome,
				reason: resp.Reason, completed: resp.Completed,
			})
		}
	}
}

// watchPeerReply closes the returned channel the first time the peer
// sends any message after the watcher is armed. It matches both the
// phone JID and the LID form of the target (incoming messages may
// carry either), ignores our own messages, and ignores messages
// timestamped before arming so an offline backlog delivered on
// connect does not stop a fresh loop. The returned func unregisters
// the handler.
func watchPeerReply(rawWA *whatsmeow.Client, target types.JID) (<-chan struct{}, func()) {
	armedAt := time.Now()
	ids := map[types.JID]bool{target.ToNonAD(): true}
	// Resolve the alternate identity (phone <-> LID) best-effort; a
	// miss only means that form will not match.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if target.Server == types.DefaultUserServer {
		if lid, err := rawWA.Store.LIDs.GetLIDForPN(ctx, target.ToNonAD()); err == nil && !lid.IsEmpty() {
			ids[lid.ToNonAD()] = true
		}
	} else if pn, err := rawWA.Store.LIDs.GetPNForLID(ctx, target.ToNonAD()); err == nil && !pn.IsEmpty() {
		ids[pn.ToNonAD()] = true
	}
	ch := make(chan struct{})
	var once sync.Once
	handlerID := rawWA.AddEventHandler(func(evt any) {
		if isPeerReply(ids, armedAt, evt) {
			once.Do(func() { close(ch) })
		}
	})
	return ch, func() { rawWA.RemoveEventHandler(handlerID) }
}

// isPeerReply reports whether evt is a fresh incoming message from
// one of the peer identities in ids.
func isPeerReply(ids map[types.JID]bool, armedAt time.Time, evt any) bool {
	msg, ok := evt.(*events.Message)
	if !ok || msg.Info.IsFromMe {
		return false
	}
	if msg.Info.Timestamp.Before(armedAt.Add(-5 * time.Second)) {
		return false
	}
	return ids[msg.Info.Sender.ToNonAD()] || ids[msg.Info.Chat.ToNonAD()]
}

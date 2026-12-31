package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/openclaw/wacli/internal/lock"
	"github.com/openclaw/wacli/internal/meowcaller"
	"github.com/openclaw/wacli/internal/out"
	"github.com/openclaw/wacli/internal/wa"
	"github.com/spf13/cobra"
	"go.mau.fi/whatsmeow/types"
)

const (
	// maxRingSeconds caps --ring-seconds so a typo cannot leave a peer's
	// phone ringing (and this process holding the store lock) for hours.
	maxRingSeconds = 300
	// hangupSendTimeout bounds the <terminate> send itself; the grace
	// period for the peer's end stanza after it is separate.
	hangupSendTimeout = 5 * time.Second
	hangupGracePeriod = 5 * time.Second
	// loopHangupGracePeriod is the shorter end-stanza grace inside a
	// --count loop: the outcome is already known, the wait only confirms
	// the peer stopped ringing before the next offer, and a full grace
	// per call would dominate the loop pace.
	loopHangupGracePeriod = 2 * time.Second
)

// callLoopOptions is one `wacli call` run: count calls, each ringing up
// to ringFor, pausing interval between calls.
type callLoopOptions struct {
	count          int
	ringFor        time.Duration
	interval       time.Duration
	hangupOnAnswer bool
	// stopOnReply ends the loop as soon as the peer sends any message:
	// the missed calls did their job, the peer is back in the chat.
	// replyCh is closed by the reply watcher when that happens; it is
	// nil when stopOnReply is off or no watcher could be armed.
	stopOnReply bool
	replyCh     <-chan struct{}
}

func (o callLoopOptions) hangupGrace() time.Duration {
	if o.count > 1 {
		return loopHangupGracePeriod
	}
	return hangupGracePeriod
}

// budget is how long the whole loop may take, for sizing the command
// timeout when the user did not set one explicitly.
func (o callLoopOptions) budget() time.Duration {
	per := o.ringFor + o.hangupGrace() + o.interval
	return time.Duration(o.count)*per + 30*time.Second
}

// callEvent is one lifecycle event of one call in a loop (index is
// 1-based). The same shape is printed locally, streamed from the sync
// process when delegated, and rendered by callEventPrinter.
type callEvent struct {
	event     string
	index     int
	total     int
	callID    string
	state     string
	outcome   string
	reason    string
	completed int
}

// newCallCmd places outbound WhatsApp voice calls through the vendored
// meowcaller stack (internal/meowcaller). It is a ring/signaling test
// tool: no audio source or sink is attached, so nothing is heard on
// either side. By default it hangs up as soon as the peer answers, or
// after --ring-seconds with no answer, whichever comes first. When
// `sync --follow` owns the store lock, the call is delegated to that
// process's live connection instead of requiring a fresh connect.
func newCallCmd(flags *rootFlags) *cobra.Command {
	var ringSeconds int
	var count int
	var interval time.Duration
	var hangupOnAnswer bool
	var stopOnReply bool

	cmd := &cobra.Command{
		Use:   "call <number>",
		Short: "Place a WhatsApp voice call (ring test, no audio)",
		Long: "Place a 1:1 WhatsApp voice call to a phone number (or user/LID JID) and\n" +
			"print each call state as it happens: calling, ringing, connecting,\n" +
			"active, ended. No microphone or speaker is attached, so no audio is\n" +
			"sent or heard; this exercises call signaling only.\n\n" +
			"With --hangup-on-answer (the default) the call is hung up the moment\n" +
			"the peer answers. Otherwise it stays up until the peer ends it, the\n" +
			"command timeout (--timeout) fires, or you interrupt (Ctrl+C), which\n" +
			"also hangs up. If nobody answers within --ring-seconds, wacli hangs\n" +
			"up and reports outcome \"timeout\".\n\n" +
			"--count repeats the call (missed-call loop), pausing --interval\n" +
			"between calls and printing progress per call; Ctrl+C hangs up the\n" +
			"current call and stops the loop. With --stop-on-reply (the\n" +
			"default) the loop also stops by itself the moment the peer sends\n" +
			"any message: the missed calls did their job and the peer is back\n" +
			"in the chat. The current call is hung up and the outcome is\n" +
			"\"reply_received\". Pass --stop-on-reply=false to ring the full\n" +
			"--count regardless of replies.\n\n" +
			"If `wacli sync --follow` is running, the call is delegated to its\n" +
			"live connection and rings immediately, without stopping sync or\n" +
			"reconnecting; message sync keeps running during the call. Without\n" +
			"a running sync, the command takes the store lock and connects\n" +
			"itself, which takes a few seconds before the ring.\n\n" +
			"Exit status is 0 whenever the call was placed and reached an outcome\n" +
			"(answered, timeout, ended, interrupted); the outcome line (or the\n" +
			"final NDJSON event with --json) says which. It is non-zero only when\n" +
			"the call could not be placed at all.",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if ringSeconds <= 0 || ringSeconds > maxRingSeconds {
				return fmt.Errorf("--ring-seconds must be between 1 and %d", maxRingSeconds)
			}
			if count < 1 || count > maxCallCount {
				return fmt.Errorf("--count must be between 1 and %d", maxCallCount)
			}
			if interval < 0 || interval > maxCallInterval {
				return fmt.Errorf("--interval must be between 0 and %s", maxCallInterval)
			}
			opts := callLoopOptions{
				count:          count,
				ringFor:        time.Duration(ringSeconds) * time.Second,
				interval:       interval,
				hangupOnAnswer: hangupOnAnswer,
				stopOnReply:    stopOnReply,
			}
			return runCall(flags, args[0], opts, cmd.Flags().Changed("timeout"))
		},
	}
	cmd.Flags().IntVar(&ringSeconds, "ring-seconds", 20, "hang up if the peer has not answered after this many seconds (max 300)")
	cmd.Flags().IntVar(&count, "count", 1, "place this many calls in a row (max 100)")
	cmd.Flags().DurationVar(&interval, "interval", time.Second, "pause between calls when --count > 1 (max 60s)")
	cmd.Flags().BoolVar(&hangupOnAnswer, "hangup-on-answer", true, "hang up as soon as the peer answers")
	cmd.Flags().BoolVar(&stopOnReply, "stop-on-reply", true, "stop the --count loop as soon as the peer sends any message")
	return cmd
}

// callEventPrinter prints call lifecycle events as human lines, or as
// NDJSON (one JSON object per line) when --json is set. Safe for
// concurrent use: meowcaller callbacks fire from its own goroutines.
type callEventPrinter struct {
	mu     sync.Mutex
	asJSON bool
	to     string
}

func (p *callEventPrinter) emit(ev callEvent) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.asJSON {
		payload := map[string]any{
			"event": ev.event,
			"to":    p.to,
			"ts":    time.Now().UTC().UnixMilli(),
			"index": ev.index,
			"total": ev.total,
		}
		if ev.callID != "" {
			payload["call_id"] = ev.callID
		}
		if ev.state != "" {
			payload["state"] = ev.state
		}
		if ev.outcome != "" {
			payload["outcome"] = ev.outcome
		}
		if ev.reason != "" {
			payload["reason"] = ev.reason
		}
		if ev.event == "summary" || ev.event == "interrupted" || ev.event == "stopped" {
			payload["completed"] = ev.completed
		}
		if b, err := json.Marshal(payload); err == nil {
			fmt.Fprintln(os.Stdout, string(b))
		}
		return
	}
	prefix := ""
	if ev.total > 1 && ev.event != "summary" && ev.event != "interrupted" && ev.event != "stopped" {
		prefix = fmt.Sprintf("[%d/%d] ", ev.index, ev.total)
	}
	switch ev.event {
	case "calling":
		fmt.Fprintf(os.Stdout, "%scalling %s (call %s)\n", prefix, p.to, ev.callID)
	case "state":
		fmt.Fprintf(os.Stdout, "%sstate: %s\n", prefix, ev.state)
	case "peer_accept":
		fmt.Fprintf(os.Stdout, "%speer answered\n", prefix)
	case "hangup":
		fmt.Fprintf(os.Stdout, "%shanging up (%s)\n", prefix, ev.reason)
	case "ended":
		line := fmt.Sprintf("%sended: outcome=%s", prefix, ev.outcome)
		if ev.reason != "" {
			line += " reason=" + ev.reason
		}
		fmt.Fprintln(os.Stdout, line)
	case "summary":
		fmt.Fprintf(os.Stdout, "done: %d/%d calls completed\n", ev.completed, ev.total)
	case "interrupted":
		fmt.Fprintf(os.Stdout, "interrupted: %d/%d calls completed\n", ev.completed, ev.total)
	case "stopped":
		fmt.Fprintf(os.Stdout, "stopped: peer replied, %d/%d calls completed\n", ev.completed, ev.total)
	default:
		fmt.Fprintf(os.Stdout, "%s%s\n", prefix, ev.event)
	}
}

func callPhaseName(phase meowcaller.CallPhase) string {
	switch phase {
	case meowcaller.CallPhaseIdle:
		return "idle"
	case meowcaller.CallPhaseCalling:
		return "calling"
	case meowcaller.CallPhaseRinging:
		return "ringing"
	case meowcaller.CallPhaseConnecting:
		return "connecting"
	case meowcaller.CallPhaseActive:
		return "active"
	case meowcaller.CallPhaseEnded:
		return "ended"
	case meowcaller.CallPhaseWaitingRoom:
		return "waiting_room"
	default:
		return "unknown"
	}
}

// validateCallTarget rejects anything that is not a plain user/LID JID
// with a numeric user part: group/newsletter/broadcast servers, a
// device/agent (AD) part, and non-numeric users that ParseUserOrJID lets
// through when the target is given as an explicit JID.
func validateCallTarget(toJID types.JID, target string) error {
	if toJID.Server != types.DefaultUserServer && toJID.Server != types.HiddenUserServer {
		return fmt.Errorf("call target must be a phone number or user/LID JID, got %q", target)
	}
	if toJID.Device != 0 || toJID.RawAgent != 0 || toJID.Integrator != 0 {
		return fmt.Errorf("call target must not include a device part, got %q", target)
	}
	for _, ch := range toJID.User {
		if ch < '0' || ch > '9' {
			return fmt.Errorf("call target user must be numeric, got %q", target)
		}
	}
	// Phone JIDs are 7-15 digits (E.164); LIDs are numeric IDs that can
	// run longer, so only bound them loosely.
	if toJID.Server == types.DefaultUserServer {
		if len(toJID.User) < 7 || len(toJID.User) > 15 {
			return fmt.Errorf("call target must be a 7-15 digit phone number, got %q", target)
		}
	} else if len(toJID.User) == 0 || len(toJID.User) > 20 {
		return fmt.Errorf("call target LID must be 1-20 digits, got %q", target)
	}
	return nil
}

// isSelfCallTarget reports whether toJID is one of our own identities
// (phone JID or LID, compared without any device part).
func isSelfCallTarget(toJID types.JID, own ...types.JID) bool {
	for _, self := range own {
		if !self.IsEmpty() && self.ToNonAD() == toJID.ToNonAD() {
			return true
		}
	}
	return false
}

func runCall(flags *rootFlags, target string, opts callLoopOptions, timeoutChanged bool) error {
	if err := flags.requireWritable(); err != nil {
		return err
	}
	toJID, err := wa.ParseUserOrJID(target)
	if err != nil {
		return err
	}
	if err := validateCallTarget(toJID, target); err != nil {
		return err
	}

	sigCtx, stopSignals := signalContextWithEvents(out.NewEventWriter(os.Stderr, flags.events))
	defer stopSignals()
	// A --count loop can legitimately outlast the default command
	// timeout; only an explicit --timeout bounds it tighter.
	ctx := sigCtx
	var cancel context.CancelFunc
	if timeoutChanged || opts.budget() <= commandTimeout(flags) {
		ctx, cancel = withTimeout(sigCtx, flags)
	} else {
		ctx, cancel = context.WithTimeout(sigCtx, opts.budget())
	}
	defer cancel()

	printer := &callEventPrinter{asJSON: flags.asJSON, to: toJID.String()}

	// Lock + auth first, then install meowcaller on the raw whatsmeow
	// client BEFORE connecting: its <ack>/<call> interception must be in
	// place before the receive loop starts. Deliberately not
	// openLiveApp, which connects before we could hook. If sync already
	// owns the lock, delegate to its live connection instead.
	a, lk, err := newApp(ctx, flags, true, false)
	if err != nil {
		if !lock.IsLocked(err) {
			return err
		}
		hangupOnAnswer := opts.hangupOnAnswer
		stopOnReply := opts.stopOnReply
		completed, derr := delegateCall(ctx, flags, sendDelegateRequest{
			To:             toJID.String(),
			RingSeconds:    int(opts.ringFor / time.Second),
			HangupOnAnswer: &hangupOnAnswer,
			StopOnReply:    &stopOnReply,
			CallCount:      opts.count,
			CallIntervalMS: durationMillis(opts.interval),
		}, printer.emit)
		if errors.Is(derr, errSendDelegateUnavailable) {
			// Lock held but no delegate socket: some other wacli
			// process owns the store. Report the lock, as before.
			return err
		}
		if derr != nil {
			return derr
		}
		if opts.count > 1 {
			printer.emit(callEvent{event: "summary", total: opts.count, completed: completed})
		}
		return nil
	}
	defer closeApp(a, lk)

	if err := a.EnsureAuthed(ctx); err != nil {
		return err
	}
	rawWA, err := a.WhatsmeowClient()
	if err != nil {
		return err
	}
	if isSelfCallTarget(toJID, rawWA.Store.GetJID(), rawWA.Store.GetLID()) {
		return fmt.Errorf("call target %q is your own number", target)
	}
	// Offer gate closed: this command only places outbound calls, so
	// inbound offers must not be engaged (no <preaccept>, no decryption,
	// no media) while it runs.
	caller := meowcaller.NewClient(rawWA, meowcaller.WithOfferGate(func(meowcaller.IncomingOffer) bool {
		return false
	}))
	if err := caller.HookError(); err != nil {
		return fmt.Errorf("voice calling unavailable: %w", err)
	}
	if opts.stopOnReply {
		// Arm the reply watcher before connecting so a message that
		// arrives with the connect backlog still stops the loop; the
		// watcher ignores messages timestamped before it was armed.
		replyCh, stopWatching := watchPeerReply(rawWA, toJID)
		defer stopWatching()
		opts.replyCh = replyCh
	}
	// Detached socket: SIGINT/SIGTERM/--timeout cancels ctx, and the
	// <terminate> hangup that follows must still reach the peer, so the
	// websocket must not be closed by that cancellation. closeApp
	// (deferred above) disconnects once the hangup has had its chance.
	if err := a.ConnectDetachedSocket(ctx); err != nil {
		return err
	}

	completed, err := runCallLoop(ctx, func(ctx context.Context) (callHandle, error) {
		return caller.Call(ctx, toJID.String())
	}, opts, printer.emit)
	if err != nil {
		return fmt.Errorf("place call to %s: %w", toJID, err)
	}
	if opts.count > 1 {
		printer.emit(callEvent{event: "summary", total: opts.count, completed: completed})
	}
	return nil
}

// runCallLoop places opts.count calls in a row, emitting each call's
// events, and returns how many reached an outcome. Interrupting ctx
// hangs up the current call, emits "interrupted", and stops the loop
// without an error. A place failure returns the completed count and the
// error; the caller decides how to report it.
func runCallLoop(
	ctx context.Context,
	place func(context.Context) (callHandle, error),
	opts callLoopOptions,
	emit func(callEvent),
) (int, error) {
	completed := 0
	replyArrived := func() bool {
		if opts.replyCh == nil {
			return false
		}
		select {
		case <-opts.replyCh:
			return true
		default:
			return false
		}
	}
	for i := 1; i <= opts.count; i++ {
		if replyArrived() {
			emit(callEvent{event: "stopped", index: i - 1, total: opts.count, reason: "reply_received", completed: completed})
			return completed, nil
		}
		if i > 1 && opts.interval > 0 {
			timer := time.NewTimer(opts.interval)
			select {
			case <-ctx.Done():
				timer.Stop()
				emit(callEvent{event: "interrupted", index: i - 1, total: opts.count, completed: completed})
				return completed, nil
			case <-opts.replyCh:
				timer.Stop()
				emit(callEvent{event: "stopped", index: i - 1, total: opts.count, reason: "reply_received", completed: completed})
				return completed, nil
			case <-timer.C:
			}
		}
		call, err := place(ctx)
		if err != nil {
			if ctx.Err() != nil && completed > 0 {
				emit(callEvent{event: "interrupted", index: i - 1, total: opts.count, completed: completed})
				return completed, nil
			}
			return completed, err
		}
		outcome, reason := runOneCall(ctx, call, opts, i, emit)
		completed++
		emit(callEvent{event: "ended", index: i, total: opts.count, callID: call.ID(), outcome: outcome, reason: reason, completed: completed})
		if outcome == "interrupted" {
			if opts.count > 1 {
				emit(callEvent{event: "interrupted", index: i, total: opts.count, completed: completed})
			}
			return completed, nil
		}
		if outcome == "reply_received" {
			emit(callEvent{event: "stopped", index: i, total: opts.count, reason: "reply_received", completed: completed})
			return completed, nil
		}
	}
	return completed, nil
}

// runOneCall wires listeners on a placed call and blocks until its
// outcome (see waitForCallOutcome).
func runOneCall(ctx context.Context, call callHandle, opts callLoopOptions, index int, emit func(callEvent)) (outcome, reason string) {
	base := callEvent{index: index, total: opts.count, callID: call.ID()}
	ev := base
	ev.event = "calling"
	emit(ev)

	accepted := make(chan struct{})
	var acceptOnce sync.Once
	ended := make(chan string, 1)
	var endOnce sync.Once

	// Register listeners immediately after placing the call.
	// OnPeerAccept fires at once if acceptance already arrived;
	// OnStateChange only reports transitions from here on, so also emit
	// the current state.
	call.OnStateChange(func(phase meowcaller.CallPhase) {
		ev := base
		ev.event = "state"
		ev.state = callPhaseName(phase)
		emit(ev)
	})
	call.OnPeerAccept(func() {
		ev := base
		ev.event = "peer_accept"
		emit(ev)
		acceptOnce.Do(func() { close(accepted) })
	})
	call.OnEnd(func(reason string) {
		endOnce.Do(func() { ended <- reason })
	})
	ev = base
	ev.event = "state"
	ev.state = callPhaseName(call.State())
	emit(ev)
	if call.State() == meowcaller.CallPhaseEnded {
		// The peer ended the call before OnEnd was registered.
		endOnce.Do(func() { ended <- "" })
	}

	return waitForCallOutcome(ctx, call, func(why string) {
		ev := base
		ev.event = "hangup"
		ev.reason = why
		emit(ev)
	}, accepted, ended, opts)
}

// waitForCallOutcome blocks until the call ends, is answered (with
// hangup-on-answer), the ring timer expires, or ctx is cancelled by
// SIGINT, SIGTERM, --timeout, or a delegated caller disconnecting —
// hanging up in every case except a peer-initiated end. It returns the
// outcome and the OnEnd reason ("" if the peer never sent one within
// the grace period).
func waitForCallOutcome(
	ctx context.Context,
	call callHandle,
	onHangup func(why string),
	accepted <-chan struct{},
	ended <-chan string,
	opts callLoopOptions,
) (outcome, reason string) {
	ringTimer := time.NewTimer(opts.ringFor)
	defer ringTimer.Stop()
	ringC := ringTimer.C

	hangupAndWait := func(why string) string {
		onHangup(why)
		// Bound the <terminate> send: on the standalone path it runs on
		// a detached socket so an interrupt cannot close the websocket
		// under it, and in the sync process the connection outlives the
		// request; either way a wedged send must not hang the loop. The
		// send goroutine is abandoned on timeout.
		hangupDone := make(chan error, 1)
		go func() { hangupDone <- call.Hangup() }()
		select {
		case err := <-hangupDone:
			if err != nil {
				fmt.Fprintf(os.Stderr, "hangup: %v\n", err)
			}
		case <-time.After(hangupSendTimeout):
			fmt.Fprintf(os.Stderr, "hangup: send did not complete within %s\n", hangupSendTimeout)
		}
		// Grace period for the peer/server end stanza; independent of
		// ctx, which may already be cancelled by the interrupt that got
		// us here. An interrupt keeps it short: the outcome is known and
		// the call slot should free up for the next request.
		grace := opts.hangupGrace()
		if why == "interrupted" && grace > time.Second {
			grace = time.Second
		}
		select {
		case r := <-ended:
			return r
		case <-time.After(grace):
			return ""
		}
	}

	answered := false
	for {
		select {
		case r := <-ended:
			if answered {
				return "answered", r
			}
			return "ended", r
		case <-accepted:
			answered = true
			accepted = nil // one-shot; disable this case
			if opts.hangupOnAnswer {
				return "answered", hangupAndWait("peer answered")
			}
			// Answered: the ring deadline no longer applies. Drain the
			// timer in case it fired concurrently, and disable the case
			// so a late ring expiry cannot hang up an answered call.
			stopAndDrainTimer(ringTimer)
			ringC = nil
		case <-ringC:
			if answered {
				ringC = nil
				continue
			}
			return "timeout", hangupAndWait("ring timeout")
		case <-opts.replyCh:
			// The peer is back in the chat; ringing on would be noise.
			// Hang up now and let the loop stop.
			return "reply_received", hangupAndWait("reply received")
		case <-ctx.Done():
			if answered {
				return "answered", hangupAndWait("interrupted")
			}
			return "interrupted", hangupAndWait("interrupted")
		}
	}
}

// stopAndDrainTimer stops t and removes a pending expiry, if any, so a
// timer that fired concurrently with the stop cannot be observed later.
func stopAndDrainTimer(t *time.Timer) {
	if !t.Stop() {
		select {
		case <-t.C:
		default:
		}
	}
}

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"time"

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
)

// newCallCmd places one outbound WhatsApp voice call through the vendored
// meowcaller stack (internal/meowcaller). It is a ring/signaling test tool:
// no audio source or sink is attached, so nothing is heard on either side.
// By default it hangs up as soon as the peer answers, or after
// --ring-seconds with no answer, whichever comes first.
func newCallCmd(flags *rootFlags) *cobra.Command {
	var ringSeconds int
	var hangupOnAnswer bool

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
			"Exit status is 0 whenever the call was placed and reached an outcome\n" +
			"(answered, timeout, ended, interrupted); the outcome line (or the\n" +
			"final NDJSON event with --json) says which. It is non-zero only when\n" +
			"the call could not be placed at all.\n\n" +
			"The store lock is required: stop `wacli sync --follow` first, or the\n" +
			"command fails to acquire the lock.",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if ringSeconds <= 0 || ringSeconds > maxRingSeconds {
				return fmt.Errorf("--ring-seconds must be between 1 and %d", maxRingSeconds)
			}
			return runCall(flags, args[0], time.Duration(ringSeconds)*time.Second, hangupOnAnswer)
		},
	}
	cmd.Flags().IntVar(&ringSeconds, "ring-seconds", 20, "hang up if the peer has not answered after this many seconds (max 300)")
	cmd.Flags().BoolVar(&hangupOnAnswer, "hangup-on-answer", true, "hang up as soon as the peer answers")
	return cmd
}

// callEventPrinter prints call lifecycle events as human lines, or as NDJSON
// (one JSON object per line) when --json is set. Safe for concurrent use:
// meowcaller callbacks fire from its own goroutines.
type callEventPrinter struct {
	mu     sync.Mutex
	asJSON bool
	to     string
	callID string
}

func (p *callEventPrinter) emit(event string, fields map[string]any) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.asJSON {
		payload := map[string]any{
			"event": event,
			"to":    p.to,
			"ts":    time.Now().UTC().UnixMilli(),
		}
		if p.callID != "" {
			payload["call_id"] = p.callID
		}
		for k, v := range fields {
			payload[k] = v
		}
		if b, err := json.Marshal(payload); err == nil {
			fmt.Fprintln(os.Stdout, string(b))
		}
		return
	}
	switch event {
	case "calling":
		fmt.Fprintf(os.Stdout, "calling %s (call %s)\n", p.to, p.callID)
	case "state":
		fmt.Fprintf(os.Stdout, "state: %s\n", fields["state"])
	case "peer_accept":
		fmt.Fprintln(os.Stdout, "peer answered")
	case "hangup":
		fmt.Fprintf(os.Stdout, "hanging up (%s)\n", fields["reason"])
	case "ended":
		line := fmt.Sprintf("ended: outcome=%s", fields["outcome"])
		if reason, _ := fields["reason"].(string); reason != "" {
			line += " reason=" + reason
		}
		fmt.Fprintln(os.Stdout, line)
	default:
		fmt.Fprintln(os.Stdout, event)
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

func runCall(flags *rootFlags, target string, ringFor time.Duration, hangupOnAnswer bool) error {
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
	ctx, cancel := withTimeout(sigCtx, flags)
	defer cancel()

	// Lock + auth first, then install meowcaller on the raw whatsmeow client
	// BEFORE connecting: its <ack>/<call> interception must be in place
	// before the receive loop starts. Deliberately not openLiveApp, which
	// connects before we could hook.
	a, lk, err := newApp(ctx, flags, true, false)
	if err != nil {
		return err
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
	// Offer gate closed: this command only places one outbound call, so
	// inbound offers must not be engaged (no <preaccept>, no decryption,
	// no media) while it runs.
	caller := meowcaller.NewClient(rawWA, meowcaller.WithOfferGate(func(meowcaller.IncomingOffer) bool {
		return false
	}))
	if err := caller.HookError(); err != nil {
		return fmt.Errorf("voice calling unavailable: %w", err)
	}
	// Detached socket: SIGINT/SIGTERM/--timeout cancels ctx, and the
	// <terminate> hangup that follows must still reach the peer, so the
	// websocket must not be closed by that cancellation. closeApp (deferred
	// above) disconnects once the hangup has had its chance.
	if err := a.ConnectDetachedSocket(ctx); err != nil {
		return err
	}

	printer := &callEventPrinter{asJSON: flags.asJSON, to: toJID.String()}
	call, err := caller.Call(ctx, toJID.String())
	if err != nil {
		return fmt.Errorf("place call to %s: %w", toJID, err)
	}
	printer.mu.Lock()
	printer.callID = call.ID()
	printer.mu.Unlock()
	printer.emit("calling", map[string]any{"ring_seconds": int(ringFor / time.Second)})

	accepted := make(chan struct{})
	var acceptOnce sync.Once
	ended := make(chan string, 1)
	var endOnce sync.Once

	// Register listeners immediately after placing the call. OnPeerAccept
	// fires at once if acceptance already arrived; OnStateChange only
	// reports transitions from here on, so also print the current state.
	call.OnStateChange(func(phase meowcaller.CallPhase) {
		printer.emit("state", map[string]any{"state": callPhaseName(phase)})
	})
	call.OnPeerAccept(func() {
		printer.emit("peer_accept", nil)
		acceptOnce.Do(func() { close(accepted) })
	})
	call.OnEnd(func(reason string) {
		endOnce.Do(func() { ended <- reason })
	})
	printer.emit("state", map[string]any{"state": callPhaseName(call.State())})
	if call.State() == meowcaller.CallPhaseEnded {
		// The peer ended the call before OnEnd was registered.
		endOnce.Do(func() { ended <- "" })
	}

	outcome, reason := waitForCallOutcome(ctx, call, printer, accepted, ended, ringFor, hangupOnAnswer)
	printer.emit("ended", map[string]any{"outcome": outcome, "reason": reason})
	return nil
}

// waitForCallOutcome blocks until the call ends, is answered (with
// hangup-on-answer), the ring timer expires, or ctx is cancelled by SIGINT,
// SIGTERM, or the command timeout — hanging up in every case except a
// peer-initiated end. It returns the outcome and the OnEnd reason ("" if the
// peer never sent one within the grace period).
func waitForCallOutcome(
	ctx context.Context,
	call *meowcaller.Call,
	printer *callEventPrinter,
	accepted <-chan struct{},
	ended <-chan string,
	ringFor time.Duration,
	hangupOnAnswer bool,
) (outcome, reason string) {
	ringTimer := time.NewTimer(ringFor)
	defer ringTimer.Stop()
	ringC := ringTimer.C

	hangupAndWait := func(why string) string {
		printer.emit("hangup", map[string]any{"reason": why})
		// Bound the <terminate> send: it runs on a detached socket (see
		// runCall) so an interrupt cannot close the websocket under it,
		// but a wedged send must not hang the command either. The send
		// goroutine is abandoned on timeout; closeApp disconnects next.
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
		// Grace period for the peer/server end stanza; independent of ctx,
		// which may already be cancelled by the interrupt that got us here.
		select {
		case r := <-ended:
			return r
		case <-time.After(hangupGracePeriod):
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
			if hangupOnAnswer {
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

package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/openclaw/wacli/internal/app"
	"github.com/openclaw/wacli/internal/linkpreview"
	"github.com/openclaw/wacli/internal/out"
	"github.com/spf13/cobra"
)

const (
	maxBatchMessages   = 1000
	maxBatchInputBytes = 5 << 20 // 5 MiB
	minBatchInterval   = 100 * time.Millisecond
	// maxBatchInFlight bounds concurrent no-confirm sends. Whatsmeow
	// serializes the wire send itself, so a deeper queue only piles up
	// goroutines waiting on its lock; when the window is full the
	// dispatcher applies backpressure instead of queueing unboundedly.
	maxBatchInFlight = 32
	// defaultBatchValidateWait is how long --validate-at-end waits for
	// delivery receipts after the last send settles.
	defaultBatchValidateWait = 15 * time.Second
	maxBatchValidateWait     = 5 * time.Minute
	// batchNoConfirmKind is a separate delegate kind so an older
	// sync --follow daemon rejects no-confirm/validate batches instead of
	// silently running them in confirm mode (it would ignore the new
	// JSON fields).
	batchKind          = "batch"
	batchNoConfirmKind = "batch_no_confirm"
)

func isBatchKind(kind string) bool {
	return kind == batchKind || kind == batchNoConfirmKind
}

type batchSendResult struct {
	Index        int    `json:"index"`
	ID           string `json:"id"`
	StoreWarning string `json:"store_warning,omitempty"`
}

type batchSender func(ctx context.Context, index int, message string) (batchSendResult, error)

// batchFailure is one message that was dispatched but not accepted.
type batchFailure struct {
	Index int    `json:"index"`
	Error string `json:"error"`
}

// batchValidation is the end-of-batch delivery report. Accepted counts
// sends WhatsApp acknowledged; Delivered/Read count messages with a
// recipient receipt seen by the end of the wait; Pending is accepted but
// no receipt yet (not proof of failure: the recipient may simply be
// offline, or the receipt may arrive after the wait).
type batchValidation struct {
	Accepted  int `json:"accepted"`
	Failed    int `json:"failed"`
	Delivered int `json:"delivered"`
	Read      int `json:"read"`
	Pending   int `json:"pending"`
}

type batchOutcome struct {
	Results  []batchSendResult
	Failures []batchFailure
}

// batchOptions carries the no-confirm/validate choices shared by the
// direct and delegated paths.
type batchOptions struct {
	noConfirm    bool
	validate     bool
	validateWait time.Duration
}

func (o batchOptions) delegateKind() string {
	if o.noConfirm || o.validate {
		return batchNoConfirmKind
	}
	return batchKind
}

func validateBatchOptions(opts batchOptions) error {
	if opts.validateWait < 0 || opts.validateWait > maxBatchValidateWait {
		return fmt.Errorf("--validate-wait must be between 0 and %s", maxBatchValidateWait)
	}
	return nil
}

func newSendBatchCmd(flags *rootFlags) *cobra.Command {
	var to string
	var pick int
	var file string
	var interval time.Duration
	var allowSelf bool
	var preview bool
	var opts batchOptions
	opts.validateWait = defaultBatchValidateWait
	postSendWait := postSendRetryReceiptWait

	cmd := &cobra.Command{
		Use:   "batch",
		Short: "Send multiple text messages in one session",
		Long: `Send multiple text messages over one WhatsApp connection.

Messages are read one per line from --file, or from stdin when --file is
omitted. Blank lines are ignored. The interval is measured from the start of
one send to the start of the next, so a slow send does not add a second full
delay. Link previews are disabled by default to keep the batch fast; pass
--preview to fetch them.

By default (confirm mode) each send waits for WhatsApp to acknowledge it
before the next one starts, and the batch stops at the first failure.
--no-confirm instead dispatches each message at the interval without
waiting for the previous acknowledgement, so a slow acknowledgement does
not stretch the pace; up to 32 sends may be in flight at once. A failed
message no longer stops the batch: every failure is reported at the end.
The command still waits for all dispatched sends to settle before exiting,
so no message is abandoned mid-flight. Note WhatsApp itself may still pace
or reject rapid sends; --no-confirm removes only the local wait.

--validate-at-end adds an end-of-batch delivery report: after the last
send settles it waits up to --validate-wait for recipient delivery/read
receipts and reports accepted/failed/delivered/read/pending counts.
"Pending" means accepted by WhatsApp but no receipt seen yet (for example
the recipient is offline); it is not proof of failure. Validation works
with or without --no-confirm.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			if to == "" {
				return fmt.Errorf("--to is required")
			}
			if err := flags.requireWritable(); err != nil {
				return err
			}
			if err := validateBatchInterval(interval); err != nil {
				return err
			}
			if err := validateBatchOptions(opts); err != nil {
				return err
			}
			messages, err := readBatchMessages(cmd.InOrStdin(), file)
			if err != nil {
				return err
			}
			if err := validateBatchTimeout(flags.timeout, len(messages), interval, postSendWait, opts); err != nil {
				return err
			}

			sigCtx, stopSignals := signalContextWithEvents(out.NewEventWriter(os.Stderr, flags.events))
			defer stopSignals()
			ctx, cancel := withTimeout(sigCtx, flags)
			defer cancel()

			a, lk, err := newApp(ctx, flags, true, false)
			if err != nil {
				return delegateBatchAndPrint(ctx, flags, err, sendDelegateRequest{
					Kind:           opts.delegateKind(),
					To:             to,
					Pick:           pick,
					Messages:       messages,
					IntervalMS:     durationMillis(interval),
					NoPreview:      !preview,
					AllowSelf:      allowSelf,
					PostSendWaitMS: durationMillis(postSendWait),
					NoConfirm:      opts.noConfirm,
					ValidateAtEnd:  opts.validate,
					ValidateWaitMS: durationMillis(opts.validateWait),
				})
			}
			defer closeApp(a, lk)

			if err := a.EnsureAuthed(ctx); err != nil {
				return err
			}
			toJID, err := resolveRecipient(a, to, recipientOptions{pick: pick, asJSON: flags.asJSON})
			if err != nil {
				return err
			}
			if !allowSelf {
				if err := validateTextRecipient(a.WA(), toJID); err != nil {
					return err
				}
			}
			toJID, err = connectForSend(ctx, a, toJID)
			if err != nil {
				return err
			}

			previews, previewWarnings := fetchBatchPreviews(ctx, messages, !preview)
			var printMu sync.Mutex
			var persistMu sync.Mutex
			outcome, sendErr := runBatchMode(ctx, messages, interval, opts.noConfirm, func(ctx context.Context, index int, message string) (batchSendResult, error) {
				previewValue, linkPreviewWarning := previews[index], previewWarnings[index]
				// No-confirm sends run concurrently: a reconnect-retry from
				// one goroutine would disconnect the others mid-flight and
				// could duplicate messages, so it is disabled there.
				reconnect := reconnectForSend(a)
				if opts.noConfirm {
					reconnect = nil
				}
				msgID, storeErr, err := sendTextWithHistory(ctx, a, reconnect, toJID, message, "", "", previewValue, nil, textEphemeralOptions{}, textSendOptions{allowSelf: allowSelf, persistMu: &persistMu, warn: func(msg string) {
					printMu.Lock()
					defer printMu.Unlock()
					warnSend(os.Stderr, msg)
				}})
				if err != nil {
					return batchSendResult{}, err
				}
				printMu.Lock()
				warnLinkPreviewSkipped(os.Stderr, linkPreviewWarning)
				result := batchSendResult{Index: index + 1, ID: string(msgID)}
				if storeErr != nil {
					result.StoreWarning = storeErr.Error()
					warnSendStoreFailure(os.Stderr, string(msgID), storeErr)
				}
				if !flags.asJSON {
					fmt.Fprintf(os.Stdout, "Sent %d/%d to %s (id %s)\n", index+1, len(messages), toJID.String(), msgID)
				}
				printMu.Unlock()
				return result, nil
			})
			validation := finishBatch(ctx, a, canonicalOutboundChat(ctx, a.WA(), toJID).String(), outcome, opts, postSendWait)
			if flags.asJSON {
				body := map[string]any{
					"sent":       sendErr == nil,
					"to":         toJID.String(),
					"sent_count": len(outcome.Results),
					"total":      len(messages),
					"results":    outcome.Results,
				}
				if len(outcome.Failures) > 0 {
					body["failures"] = outcome.Failures
				}
				if validation != nil {
					body["validation"] = validation
				}
				if sendErr != nil {
					body["error"] = sendErr.Error()
				}
				if err := out.WriteJSON(os.Stdout, body); err != nil {
					return err
				}
			} else {
				printBatchSummary(os.Stdout, outcome, len(messages), validation)
			}
			if sendErr != nil {
				if opts.noConfirm {
					return fmt.Errorf("batch finished with %d/%d messages accepted: %w", len(outcome.Results), len(messages), sendErr)
				}
				return fmt.Errorf("batch stopped after %d/%d messages: %w", len(outcome.Results), len(messages), sendErr)
			}
			return nil
		},
	}

	cmd.Flags().StringVar(&to, "to", "", "recipient JID, phone number, or contact/group/chat name")
	cmd.Flags().IntVar(&pick, "pick", 0, "when --to is ambiguous, pick the Nth match (1-indexed)")
	cmd.Flags().StringVar(&file, "file", "", "read messages from this file, one per line (default: stdin)")
	cmd.Flags().DurationVar(&interval, "interval", time.Second, "minimum time from the start of one send to the next")
	cmd.Flags().BoolVar(&allowSelf, "allow-self", false, "allow sending to the linked account itself (delivery is not guaranteed)")
	cmd.Flags().BoolVar(&preview, "preview", false, "fetch link previews for URLs (slower; disabled by default for batch sends)")
	cmd.Flags().DurationVar(&postSendWait, "post-send-wait", postSendRetryReceiptWait, "keep the connection alive after the batch so retry receipts can be handled (0 disables)")
	cmd.Flags().BoolVar(&opts.noConfirm, "no-confirm", false, "dispatch each message at the interval without waiting for the previous WhatsApp acknowledgement; failures are collected and reported at the end instead of stopping the batch")
	cmd.Flags().BoolVar(&opts.validate, "validate-at-end", false, "after the batch, wait for delivery/read receipts and report accepted/failed/delivered/read/pending counts")
	cmd.Flags().DurationVar(&opts.validateWait, "validate-wait", defaultBatchValidateWait, "with --validate-at-end, how long to wait for delivery receipts after the last send (0 checks once, immediately)")
	return cmd
}

// printBatchSummary prints the failure list and validation report in text
// mode. Per-message "Sent" lines are printed as sends settle.
func printBatchSummary(w io.Writer, outcome batchOutcome, total int, validation *batchValidation) {
	for _, failure := range outcome.Failures {
		fmt.Fprintf(w, "Failed %d/%d: %s\n", failure.Index, total, failure.Error)
	}
	if validation != nil {
		fmt.Fprintf(w, "Validation: accepted %d, failed %d, delivered %d, read %d, pending %d (of %d)\n",
			validation.Accepted, validation.Failed, validation.Delivered, validation.Read, validation.Pending, total)
	}
}

func validateBatchInterval(interval time.Duration) error {
	if interval < minBatchInterval {
		return fmt.Errorf("--interval must be at least %s", minBatchInterval)
	}
	if interval > time.Hour {
		return fmt.Errorf("--interval must be at most 1h")
	}
	return nil
}

func validateBatchTimeout(timeout time.Duration, count int, interval, postSendWait time.Duration, opts batchOptions) error {
	if timeout <= 0 {
		return fmt.Errorf("--timeout must be positive for send batch")
	}
	if postSendWait < 0 || postSendWait > time.Minute {
		return fmt.Errorf("--post-send-wait must be between 0 and 1m")
	}
	if count < 1 {
		return fmt.Errorf("batch input contains no messages")
	}
	// Reserve time for connection setup and the final wait (validation
	// replaces the post-send wait; both keep the connection alive for
	// retry receipts). The individual sends also take time, so this is a
	// minimum, not a guarantee. Compare by division so a huge interval
	// cannot overflow the estimate.
	finalWait := postSendWait
	if opts.validate {
		finalWait = opts.validateWait
	}
	reserve := finalWait + 10*time.Second
	if reserve >= timeout {
		return fmt.Errorf("batch needs at least %s before message intervals, but --timeout is %s; increase --timeout", reserve.Round(time.Second), timeout)
	}
	if count > 1 && interval >= (timeout-reserve)/time.Duration(count-1) {
		needed := time.Duration(count-1)*interval + reserve
		return fmt.Errorf("batch needs at least %s at this interval, but --timeout is %s; increase --timeout", needed.Round(time.Second), timeout)
	}
	return nil
}

func fetchBatchPreviews(ctx context.Context, messages []string, disabled bool) ([]*linkpreview.Preview, []string) {
	previews := make([]*linkpreview.Preview, len(messages))
	warnings := make([]string, len(messages))
	if disabled {
		return previews, warnings
	}
	for i, message := range messages {
		previews[i], warnings[i] = fetchLinkPreview(ctx, message, false)
	}
	return previews, warnings
}

func readBatchMessages(stdin io.Reader, file string) ([]string, error) {
	var data []byte
	var err error
	if file != "" {
		data, err = readRegularFileLimited(file, maxBatchInputBytes)
		if err != nil {
			return nil, fmt.Errorf("read batch file: %w", err)
		}
	} else {
		if stdin == nil {
			return nil, fmt.Errorf("no batch input: pass --file or pipe messages on stdin")
		}
		data, err = io.ReadAll(io.LimitReader(stdin, maxBatchInputBytes+1))
		if err != nil {
			return nil, fmt.Errorf("read batch stdin: %w", err)
		}
		if int64(len(data)) > maxBatchInputBytes {
			return nil, fmt.Errorf("batch input too large; maximum size is %d bytes", maxBatchInputBytes)
		}
	}
	return parseBatchMessages(string(data))
}

func parseBatchMessages(input string) ([]string, error) {
	input = strings.ReplaceAll(input, "\r\n", "\n")
	input = strings.ReplaceAll(input, "\r", "\n")
	lines := strings.Split(input, "\n")
	messages := make([]string, 0, len(lines))
	for _, line := range lines {
		if strings.TrimSpace(line) == "" {
			continue
		}
		messages = append(messages, line)
		if len(messages) > maxBatchMessages {
			return nil, fmt.Errorf("batch has more than %d messages", maxBatchMessages)
		}
	}
	if len(messages) == 0 {
		return nil, fmt.Errorf("batch input contains no messages")
	}
	return messages, nil
}

func runBatchSend(ctx context.Context, messages []string, interval time.Duration, send batchSender) ([]batchSendResult, error) {
	return runBatchSendWithClock(ctx, messages, interval, send, time.Now, sleepWithContext)
}

func runBatchSendWithClock(ctx context.Context, messages []string, interval time.Duration, send batchSender, now func() time.Time, sleep func(context.Context, time.Duration)) ([]batchSendResult, error) {
	if err := validateBatchInterval(interval); err != nil {
		return nil, err
	}
	if len(messages) == 0 {
		return nil, fmt.Errorf("batch input contains no messages")
	}
	if len(messages) > maxBatchMessages {
		return nil, fmt.Errorf("batch has more than %d messages", maxBatchMessages)
	}

	results := make([]batchSendResult, 0, len(messages))
	var previousStart time.Time
	for i, message := range messages {
		if i > 0 {
			if remaining := interval - now().Sub(previousStart); remaining > 0 {
				sleep(ctx, remaining)
			}
			if err := ctx.Err(); err != nil {
				return results, err
			}
		}
		previousStart = now()
		result, err := send(ctx, i, message)
		if err != nil {
			return results, fmt.Errorf("message %d/%d: %w", i+1, len(messages), err)
		}
		if result.Index == 0 {
			result.Index = i + 1
		}
		results = append(results, result)
	}
	return results, nil
}

// runBatchMode dispatches to confirm or no-confirm execution. Confirm mode
// keeps the original stop-at-first-failure semantics; no-confirm collects
// every failure.
func runBatchMode(ctx context.Context, messages []string, interval time.Duration, noConfirm bool, send batchSender) (batchOutcome, error) {
	if !noConfirm {
		results, err := runBatchSend(ctx, messages, interval, send)
		return batchOutcome{Results: results}, err
	}
	return runBatchSendNoConfirm(ctx, messages, interval, send)
}

func runBatchSendNoConfirm(ctx context.Context, messages []string, interval time.Duration, send batchSender) (batchOutcome, error) {
	return runBatchSendNoConfirmWithClock(ctx, messages, interval, send, maxBatchInFlight, time.Now, sleepWithContext)
}

// runBatchSendNoConfirmWithClock dispatches sends start-to-start at the
// interval without waiting for each send to settle. At most maxInFlight
// sends run at once; a full window backpressures the dispatcher. Results
// and failures come back in message order. Every dispatched send is
// awaited before returning, including after cancellation, so no goroutine
// outlives the batch. A send failure does not stop dispatch of the rest.
func runBatchSendNoConfirmWithClock(ctx context.Context, messages []string, interval time.Duration, send batchSender, maxInFlight int, now func() time.Time, sleep func(context.Context, time.Duration)) (batchOutcome, error) {
	if err := validateBatchInterval(interval); err != nil {
		return batchOutcome{}, err
	}
	if len(messages) == 0 {
		return batchOutcome{}, fmt.Errorf("batch input contains no messages")
	}
	if len(messages) > maxBatchMessages {
		return batchOutcome{}, fmt.Errorf("batch has more than %d messages", maxBatchMessages)
	}
	if maxInFlight < 1 {
		maxInFlight = 1
	}

	type slot struct {
		result batchSendResult
		err    error
		sent   bool
	}
	slots := make([]slot, len(messages))
	sem := make(chan struct{}, maxInFlight)
	var wg sync.WaitGroup
	var dispatchErr error
	var previousStart time.Time
	for i, message := range messages {
		if i > 0 {
			if remaining := interval - now().Sub(previousStart); remaining > 0 {
				sleep(ctx, remaining)
			}
		}
		if err := ctx.Err(); err != nil {
			dispatchErr = err
			break
		}
		// Acquire an in-flight slot. Blocking here is the backpressure
		// that keeps the queue bounded when acknowledgements lag.
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			dispatchErr = ctx.Err()
		}
		if dispatchErr != nil {
			break
		}
		previousStart = now()
		slots[i].sent = true
		wg.Add(1)
		go func(i int, message string) {
			defer wg.Done()
			defer func() { <-sem }()
			result, err := send(ctx, i, message)
			if err == nil && result.Index == 0 {
				result.Index = i + 1
			}
			slots[i].result = result
			slots[i].err = err
		}(i, message)
	}
	wg.Wait()

	outcome := batchOutcome{Results: make([]batchSendResult, 0, len(messages))}
	for i, sl := range slots {
		if !sl.sent {
			continue
		}
		if sl.err != nil {
			outcome.Failures = append(outcome.Failures, batchFailure{Index: i + 1, Error: sl.err.Error()})
		} else {
			outcome.Results = append(outcome.Results, sl.result)
		}
	}
	if dispatchErr != nil {
		return outcome, fmt.Errorf("dispatch stopped after %d/%d messages: %w", len(outcome.Results)+len(outcome.Failures), len(messages), dispatchErr)
	}
	if len(outcome.Failures) > 0 {
		first := outcome.Failures[0]
		return outcome, fmt.Errorf("%d/%d messages failed (first: message %d: %s)", len(outcome.Failures), len(messages), first.Index, first.Error)
	}
	return outcome, nil
}

// receiptLookup reports how many recipients delivered/read one message.
type receiptLookup func(msgID string) (delivered, read int, err error)

// validateBatchReceipts polls receipts until every accepted message shows
// a delivery receipt or the wait expires. Lookup errors count as no
// receipt yet, never as failure.
func validateBatchReceipts(ctx context.Context, outcome batchOutcome, wait time.Duration, lookup receiptLookup) batchValidation {
	return validateBatchReceiptsWithClock(ctx, outcome, wait, lookup, time.Now, sleepWithContext)
}

func validateBatchReceiptsWithClock(ctx context.Context, outcome batchOutcome, wait time.Duration, lookup receiptLookup, now func() time.Time, sleep func(context.Context, time.Duration)) batchValidation {
	validation := batchValidation{Accepted: len(outcome.Results), Failed: len(outcome.Failures)}
	deadline := now().Add(wait)
	for {
		validation.Delivered, validation.Read = 0, 0
		for _, result := range outcome.Results {
			delivered, read, err := lookup(result.ID)
			if err != nil {
				continue
			}
			if delivered > 0 {
				validation.Delivered++
			}
			if read > 0 {
				validation.Read++
			}
		}
		validation.Pending = validation.Accepted - validation.Delivered
		if validation.Pending <= 0 || wait <= 0 || !now().Before(deadline) || ctx.Err() != nil {
			return validation
		}
		remaining := deadline.Sub(now())
		if remaining > 500*time.Millisecond {
			remaining = 500 * time.Millisecond
		}
		sleep(ctx, remaining)
	}
}

// finishBatch runs the post-batch wait: validation when requested (it also
// keeps the connection alive for retry receipts), otherwise the plain
// post-send wait. Returns nil when validation was not requested.
func finishBatch(ctx context.Context, a *app.App, canonicalChatJID string, outcome batchOutcome, opts batchOptions, postSendWait time.Duration) *batchValidation {
	if !opts.validate {
		if len(outcome.Results) > 0 {
			waitForPostSendRetryReceipts(ctx, postSendWait)
		}
		return nil
	}
	validation := validateBatchReceipts(ctx, outcome, opts.validateWait, func(msgID string) (int, int, error) {
		summary, err := a.DB().MessageReceipts(canonicalChatJID, msgID)
		return summary.Delivered, summary.Read, err
	})
	return &validation
}

func delegateBatchAndPrint(ctx context.Context, flags *rootFlags, openErr error, req sendDelegateRequest) error {
	resp, delegated, err := tryDelegateSend(ctx, flags, openErr, req)
	if !delegated {
		return openErr
	}
	if err != nil && strings.Contains(err.Error(), "unsupported send kind") && isBatchKind(req.Kind) {
		err = fmt.Errorf("%w; restart sync --follow after upgrading wacli", err)
	}
	if printErr := writeDelegatedBatchOutput(flags, resp, err); printErr != nil {
		return printErr
	}
	if err != nil {
		if req.NoConfirm {
			return fmt.Errorf("batch finished with %d/%d messages accepted: %w", resp.SentCount, len(req.Messages), err)
		}
		return fmt.Errorf("batch stopped after %d/%d messages: %w", resp.SentCount, len(req.Messages), err)
	}
	return nil
}

func writeDelegatedBatchOutput(flags *rootFlags, resp sendDelegateResponse, sendErr error) error {
	if resp.PreviewWarning != "" {
		warnSend(os.Stderr, resp.PreviewWarning)
	}
	if resp.ThumbWarning != "" {
		warnSend(os.Stderr, resp.ThumbWarning)
	}
	if resp.StoreWarning != "" {
		warnSend(os.Stderr, resp.StoreWarning)
	}
	if flags.asJSON {
		body := map[string]any{
			"sent":       sendErr == nil && resp.OK,
			"to":         resp.To,
			"sent_count": resp.SentCount,
			"total":      resp.Total,
			"ids":        resp.IDs,
		}
		if resp.StoreWarning != "" {
			body["store_warning"] = resp.StoreWarning
		}
		if len(resp.BatchFailures) > 0 {
			body["failures"] = resp.BatchFailures
		}
		if resp.BatchValidation != nil {
			body["validation"] = resp.BatchValidation
		}
		if sendErr != nil {
			body["error"] = sendErr.Error()
		}
		return out.WriteJSON(os.Stdout, body)
	}
	if len(resp.BatchResults) > 0 {
		for _, result := range resp.BatchResults {
			fmt.Fprintf(os.Stdout, "Sent %d/%d to %s (id %s)\n", result.Index, resp.Total, resp.To, result.ID)
		}
	} else {
		for i, id := range resp.IDs {
			fmt.Fprintf(os.Stdout, "Sent %d/%d to %s (id %s)\n", i+1, resp.Total, resp.To, id)
		}
	}
	printBatchSummary(os.Stdout, batchOutcome{Failures: resp.BatchFailures}, resp.Total, resp.BatchValidation)
	return nil
}

func executeDelegatedBatch(ctx context.Context, a *app.App, req sendDelegateRequest) (sendDelegateResponse, error) {
	interval := millisDuration(req.IntervalMS, 0)
	if err := validateBatchInterval(interval); err != nil {
		return sendDelegateResponse{}, err
	}
	if len(req.Messages) == 0 {
		return sendDelegateResponse{}, fmt.Errorf("batch input contains no messages")
	}
	if len(req.Messages) > maxBatchMessages {
		return sendDelegateResponse{}, fmt.Errorf("batch has more than %d messages", maxBatchMessages)
	}
	totalBytes := 0
	for i, message := range req.Messages {
		if strings.TrimSpace(message) == "" {
			return sendDelegateResponse{}, fmt.Errorf("batch message %d is empty", i+1)
		}
		totalBytes += len(message) + 1
		if totalBytes > maxBatchInputBytes {
			return sendDelegateResponse{}, fmt.Errorf("batch input too large; maximum size is %d bytes", maxBatchInputBytes)
		}
	}
	if req.PostSendWaitMS < 0 || req.PostSendWaitMS > int64(time.Minute/time.Millisecond) {
		return sendDelegateResponse{}, fmt.Errorf("post-send wait must be between 0 and 1m")
	}
	opts := batchOptions{noConfirm: req.NoConfirm, validate: req.ValidateAtEnd, validateWait: millisDuration(req.ValidateWaitMS, 0)}
	if req.ValidateWaitMS < 0 {
		return sendDelegateResponse{}, fmt.Errorf("validate wait must be between 0 and %s", maxBatchValidateWait)
	}
	if err := validateBatchOptions(opts); err != nil {
		return sendDelegateResponse{}, err
	}
	toJID, err := resolveRecipient(a, req.To, recipientOptions{pick: req.Pick, asJSON: true})
	if err != nil {
		return sendDelegateResponse{}, err
	}
	if !req.AllowSelf {
		if err := validateTextRecipient(a.WA(), toJID); err != nil {
			return sendDelegateResponse{}, err
		}
	}
	toJID = warmupDelegatedRecipient(ctx, a, toJID)
	if err := warnRapidSendIfNeeded(a.StoreDir(), time.Now().UTC(), os.Stderr); err != nil {
		return sendDelegateResponse{}, err
	}

	// Warning slices are appended from concurrent no-confirm goroutines.
	var warnMu sync.Mutex
	var persistMu sync.Mutex
	var storeWarnings []string
	var previewWarnings []string
	var thumbWarnings []string
	previews, fetchedWarnings := fetchBatchPreviews(ctx, req.Messages, req.NoPreview)
	outcome, sendErr := runBatchMode(ctx, req.Messages, interval, opts.noConfirm, func(ctx context.Context, index int, message string) (batchSendResult, error) {
		previewValue := previews[index]
		if fetchedWarnings[index] != "" {
			warnMu.Lock()
			previewWarnings = append(previewWarnings, fetchedWarnings[index])
			warnMu.Unlock()
		}
		reconnect := reconnectForSend(a)
		if opts.noConfirm {
			reconnect = nil // see direct path: no reconnect under concurrency
		}
		msgID, storeErr, err := sendTextWithHistory(ctx, a, reconnect, toJID, message, "", "", previewValue, nil, textEphemeralOptions{}, textSendOptions{allowSelf: req.AllowSelf, persistMu: &persistMu, warn: func(msg string) {
			warnMu.Lock()
			defer warnMu.Unlock()
			thumbWarnings = append(thumbWarnings, msg)
		}})
		if err != nil {
			return batchSendResult{}, err
		}
		result := batchSendResult{Index: index + 1, ID: string(msgID)}
		if storeErr != nil {
			result.StoreWarning = storeErr.Error()
			warnMu.Lock()
			storeWarnings = append(storeWarnings, storeErr.Error())
			warnMu.Unlock()
		}
		return result, nil
	})
	validation := finishBatch(ctx, a, canonicalOutboundChat(ctx, a.WA(), toJID).String(), outcome, opts, millisDuration(req.PostSendWaitMS, 0))
	ids := make([]string, 0, len(outcome.Results))
	for _, result := range outcome.Results {
		ids = append(ids, result.ID)
	}
	resp := sendDelegateResponse{
		OK:              sendErr == nil,
		Sent:            len(outcome.Results) > 0,
		To:              toJID.String(),
		IDs:             ids,
		SentCount:       len(outcome.Results),
		Total:           len(req.Messages),
		BatchResults:    outcome.Results,
		BatchFailures:   outcome.Failures,
		BatchValidation: validation,
	}
	if len(storeWarnings) > 0 {
		resp.StoreWarning = strings.Join(storeWarnings, "; ")
	}
	if len(previewWarnings) > 0 {
		resp.PreviewWarning = strings.Join(previewWarnings, "; ")
	}
	if len(thumbWarnings) > 0 {
		resp.ThumbWarning = strings.Join(thumbWarnings, "; ")
	}
	return resp, sendErr
}

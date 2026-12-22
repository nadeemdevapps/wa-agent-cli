package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"strings"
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
)

type batchSendResult struct {
	Index        int    `json:"index"`
	ID           string `json:"id"`
	StoreWarning string `json:"store_warning,omitempty"`
}

type batchSender func(ctx context.Context, index int, message string) (batchSendResult, error)

func newSendBatchCmd(flags *rootFlags) *cobra.Command {
	var to string
	var pick int
	var file string
	var interval time.Duration
	var allowSelf bool
	var preview bool
	postSendWait := postSendRetryReceiptWait

	cmd := &cobra.Command{
		Use:   "batch",
		Short: "Send multiple text messages in one session",
		Long: `Send multiple text messages over one WhatsApp connection.

Messages are read one per line from --file, or from stdin when --file is
omitted. Blank lines are ignored. The interval is measured from the start of
one send to the start of the next, so a slow send does not add a second full
delay. Link previews are disabled by default to keep the batch fast; pass
--preview to fetch them.`,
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
			messages, err := readBatchMessages(cmd.InOrStdin(), file)
			if err != nil {
				return err
			}
			if err := validateBatchTimeout(flags.timeout, len(messages), interval, postSendWait); err != nil {
				return err
			}

			sigCtx, stopSignals := signalContextWithEvents(out.NewEventWriter(os.Stderr, flags.events))
			defer stopSignals()
			ctx, cancel := withTimeout(sigCtx, flags)
			defer cancel()

			a, lk, err := newApp(ctx, flags, true, false)
			if err != nil {
				return delegateBatchAndPrint(ctx, flags, err, sendDelegateRequest{
					Kind:           "batch",
					To:             to,
					Pick:           pick,
					Messages:       messages,
					IntervalMS:     durationMillis(interval),
					NoPreview:      !preview,
					AllowSelf:      allowSelf,
					PostSendWaitMS: durationMillis(postSendWait),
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
			results, sendErr := runBatchSend(ctx, messages, interval, func(ctx context.Context, index int, message string) (batchSendResult, error) {
				previewValue, linkPreviewWarning := previews[index], previewWarnings[index]
				msgID, storeErr, err := sendTextWithHistory(ctx, a, reconnectForSend(a), toJID, message, "", "", previewValue, nil, textEphemeralOptions{}, textSendOptions{allowSelf: allowSelf, warn: func(msg string) { warnSend(os.Stderr, msg) }})
				if err != nil {
					return batchSendResult{}, err
				}
				warnLinkPreviewSkipped(os.Stderr, linkPreviewWarning)
				result := batchSendResult{Index: index + 1, ID: string(msgID)}
				if storeErr != nil {
					result.StoreWarning = storeErr.Error()
					warnSendStoreFailure(os.Stderr, string(msgID), storeErr)
				}
				if !flags.asJSON {
					fmt.Fprintf(os.Stdout, "Sent %d/%d to %s (id %s)\n", index+1, len(messages), toJID.String(), msgID)
				}
				return result, nil
			})
			if len(results) > 0 {
				waitForPostSendRetryReceipts(ctx, postSendWait)
			}
			if flags.asJSON {
				body := map[string]any{
					"sent":       sendErr == nil,
					"to":         toJID.String(),
					"sent_count": len(results),
					"total":      len(messages),
					"results":    results,
				}
				if sendErr != nil {
					body["error"] = sendErr.Error()
				}
				if err := out.WriteJSON(os.Stdout, body); err != nil {
					return err
				}
			}
			if sendErr != nil {
				return fmt.Errorf("batch stopped after %d/%d messages: %w", len(results), len(messages), sendErr)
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
	return cmd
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

func validateBatchTimeout(timeout time.Duration, count int, interval, postSendWait time.Duration) error {
	if timeout <= 0 {
		return fmt.Errorf("--timeout must be positive for send batch")
	}
	if postSendWait < 0 || postSendWait > time.Minute {
		return fmt.Errorf("--post-send-wait must be between 0 and 1m")
	}
	if count < 1 {
		return fmt.Errorf("batch input contains no messages")
	}
	// Reserve time for connection setup and the final post-send wait. The
	// individual sends also take time, so this is a minimum, not a guarantee.
	// Compare by division so a huge interval cannot overflow the estimate.
	reserve := postSendWait + 10*time.Second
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

func delegateBatchAndPrint(ctx context.Context, flags *rootFlags, openErr error, req sendDelegateRequest) error {
	resp, delegated, err := tryDelegateSend(ctx, flags, openErr, req)
	if !delegated {
		return openErr
	}
	if err != nil && strings.Contains(err.Error(), `unsupported send kind "batch"`) {
		err = fmt.Errorf("%w; restart sync --follow after upgrading wacli", err)
	}
	if printErr := writeDelegatedBatchOutput(flags, resp, err); printErr != nil {
		return printErr
	}
	if err != nil {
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
		if sendErr != nil {
			body["error"] = sendErr.Error()
		}
		return out.WriteJSON(os.Stdout, body)
	}
	for i, id := range resp.IDs {
		fmt.Fprintf(os.Stdout, "Sent %d/%d to %s (id %s)\n", i+1, resp.Total, resp.To, id)
	}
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

	var storeWarnings []string
	var previewWarnings []string
	var thumbWarnings []string
	previews, fetchedWarnings := fetchBatchPreviews(ctx, req.Messages, req.NoPreview)
	results, sendErr := runBatchSend(ctx, req.Messages, interval, func(ctx context.Context, index int, message string) (batchSendResult, error) {
		previewValue := previews[index]
		if fetchedWarnings[index] != "" {
			previewWarnings = append(previewWarnings, fetchedWarnings[index])
		}
		msgID, storeErr, err := sendTextWithHistory(ctx, a, reconnectForSend(a), toJID, message, "", "", previewValue, nil, textEphemeralOptions{}, textSendOptions{allowSelf: req.AllowSelf, warn: func(msg string) { thumbWarnings = append(thumbWarnings, msg) }})
		if err != nil {
			return batchSendResult{}, err
		}
		result := batchSendResult{Index: index + 1, ID: string(msgID)}
		if storeErr != nil {
			result.StoreWarning = storeErr.Error()
			storeWarnings = append(storeWarnings, storeErr.Error())
		}
		return result, nil
	})
	if len(results) > 0 {
		waitForPostSendRetryReceipts(ctx, millisDuration(req.PostSendWaitMS, 0))
	}
	ids := make([]string, 0, len(results))
	for _, result := range results {
		ids = append(ids, result.ID)
	}
	resp := sendDelegateResponse{
		OK:        sendErr == nil,
		Sent:      len(results) > 0,
		To:        toJID.String(),
		IDs:       ids,
		SentCount: len(results),
		Total:     len(req.Messages),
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

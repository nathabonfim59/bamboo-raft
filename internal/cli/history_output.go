package cli

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"time"

	"github.com/spf13/cobra"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

const (
	// historyOutputPage is the most bytes one read of stored output returns.
	historyOutputPage = api.HistoryLogsMaxLimit
	// maxOutputPages stops a read of a server that never ends its answers.
	maxOutputPages = 1_000_000
	// maxRateLimitRetries is how often a read that the server's cap of
	// concurrent reads turned away is repeated.
	maxRateLimitRetries = 10
	// codeRateLimited is the 429 code of that answer.
	codeRateLimited = "rate_limited"
)

func newHistoryOutputCommand(a *App) *cobra.Command {
	var (
		stream string
		offset int64
	)
	cmd := &cobra.Command{
		Use:     "output SANDBOX COMMAND [--stream stdout|stderr] [--offset N]",
		Aliases: []string{"logs"},
		Short:   "Print what a past command wrote to stdout or stderr",
		Long: "Print the stored output of one command of the history, byte for byte: no\n" +
			"conversion, no added newline and nothing else on standard output, also when\n" +
			"standard output is a pipe or a file. It reads the stream in pages from --offset\n" +
			"to its end. It works while the sandbox is stopped.\n\n" +
			"The command exits 1 with the code `incomplete`, after printing what there was,\n" +
			"when the output cannot be given whole: part of it was not kept, its end is\n" +
			"missing, or the command is still running (the output so far is printed).\n" +
			"The reason is on standard error; the output is never put in a message.\n\n" +
			"With --json (and only then) one `command.logs` answer is printed per page,\n" +
			"with the data in base64, instead of the raw bytes.",
		Example: "  bbraft history output bx_abc123 cmd_abcdefghjkmn\n" +
			"  bbraft history output bx_abc123 cmd_abcdefghjkmn --stream stderr >errors.txt",
		Args:              cobra.ExactArgs(2),
		ValidArgsFunction: a.completeSandboxIDs,
		RunE: a.runE(func(ctx context.Context, args []string) error {
			if stream != "stdout" && stream != "stderr" {
				return &UsageError{Err: errors.New("--stream must be stdout or stderr")}
			}
			if offset < 0 {
				return &UsageError{Err: errors.New("--offset must not be negative")}
			}
			// Raw output is the product of this command, also in a pipe: an error
			// must never be written into it as a JSON line.
			a.out.JSON = a.out.ExplicitJSON
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			return a.historyOutput(ctx, client, args[0], args[1], stream, offset)
		}),
	}
	cmd.Flags().StringVar(&stream, "stream", "stdout", "the stream to print: stdout or stderr")
	cmd.Flags().Int64Var(&offset, "offset", 0, "the byte to start at")
	return cmd
}

// outputGap is a run of bytes the server did not keep.
type outputGap struct {
	at, bytes int64
}

// historyOutput reads the stream page by page and writes it. The bytes of a
// page are written before the next is asked for, so only one page is held, and
// whatever was read stays written when a later page fails.
func (a *App) historyOutput(ctx context.Context, client APIClient, sandboxID, commandID, stream string, start int64) error {
	var (
		next    = start
		gaps    []outputGap
		missing int64
		ended   bool
	)
	for page := 0; page < maxOutputPages; page++ {
		query := url.Values{
			"stream":   {stream},
			"offset":   {strconv.FormatInt(next, 10)},
			"limit":    {strconv.Itoa(historyOutputPage)},
			"encoding": {"base64"},
		}
		resp, err := a.readOutputPage(ctx, client, sandboxID, commandID, query)
		if err != nil {
			if ctx.Err() != nil {
				return outputCancelled()
			}
			return err
		}
		data, err := checkOutputPage(resp, commandID, stream, next)
		if err != nil {
			return err
		}
		if resp.Offset > next {
			gaps = append(gaps, outputGap{at: next, bytes: resp.Offset - next})
		}
		if err := a.writeOutputPage(resp, data); err != nil {
			return err
		}
		progressed := resp.NextOffset > next
		next = resp.NextOffset
		if resp.Done {
			if resp.NextOffset < resp.Size {
				missing = resp.Size - resp.NextOffset
			}
			ended = true
			break
		}
		if !progressed {
			// Nothing more exists yet and the command has not ended: the end of
			// what there is, which is not the end of the output.
			break
		}
	}
	return outputResult(ended, gaps, missing)
}

// writeOutputPage writes one page: its bytes, or its answer in JSON mode.
func (a *App) writeOutputPage(resp api.CommandLogsResponse, data []byte) error {
	if a.out.JSON {
		return a.out.JSONLine(resp)
	}
	if len(data) == 0 {
		return nil
	}
	if _, err := a.out.Stdout.Write(data); err != nil {
		return &CLIError{Code: "write_failed", Message: "write output failed"}
	}
	return nil
}

// checkOutputPage checks one answer against the request and returns its bytes.
// A page that does not fit its own offsets is refused, as is one that moves
// backwards: nothing is guessed from it.
func checkOutputPage(resp api.CommandLogsResponse, commandID, stream string, asked int64) ([]byte, error) {
	bad := func(why string) error {
		return &CLIError{Code: "invalid_response", Message: "the output answer is not usable: " + why}
	}
	switch {
	case resp.CommandID != commandID || resp.Stream != stream:
		return nil, bad("it is for another command or stream")
	case resp.Encoding != "base64":
		return nil, bad("it is not base64")
	case resp.Offset < asked:
		return nil, bad("it starts before the offset asked for")
	case resp.NextOffset < resp.Offset:
		return nil, bad("its next offset is before its start")
	}
	data, err := base64.StdEncoding.DecodeString(resp.Data)
	if err != nil {
		return nil, bad("its data is not base64")
	}
	if int64(len(data)) != resp.NextOffset-resp.Offset {
		return nil, bad("its length does not match its offsets")
	}
	return data, nil
}

// outputResult is the verdict of a read that went through every page.
func outputResult(ended bool, gaps []outputGap, missing int64) error {
	var problems []string
	if len(gaps) > 0 {
		var lost int64
		for _, g := range gaps {
			lost += g.bytes
		}
		problems = append(problems, fmt.Sprintf("%d bytes were not kept (the first at offset %d)", lost, gaps[0].at))
	}
	if missing > 0 {
		problems = append(problems, fmt.Sprintf("the last %d bytes are missing", missing))
	}
	if !ended {
		problems = append(problems, "the command has not ended, so more output may come")
	}
	if len(problems) == 0 {
		return nil
	}
	msg := "the output is incomplete: " + problems[0]
	for _, p := range problems[1:] {
		msg += "; " + p
	}
	return &CLIError{Code: "incomplete", Message: msg}
}

// outputCancelled is the error of a read that the caller interrupted.
func outputCancelled() error {
	return &CLIError{Code: "cancelled", Message: "cancelled: the output printed so far is incomplete"}
}

// readOutputPage reads one page. A 429 rate_limited answer is repeated after
// its retryAfterSeconds (one second without), at most [maxRateLimitRetries]
// times, for as long as ctx and the command's wait limit last.
func (a *App) readOutputPage(ctx context.Context, client APIClient, sandboxID, commandID string, query url.Values) (api.CommandLogsResponse, error) {
	wait, cancel := a.waitContext(ctx)
	defer cancel()
	for attempt := 0; ; attempt++ {
		resp, err := client.CommandHistoryLogs(wait, sandboxID, commandID, query)
		apiErr, ok := errors.AsType[*APIError](err)
		if err == nil || !ok || apiErr.Code != codeRateLimited || attempt >= maxRateLimitRetries {
			return resp, err
		}
		seconds := min(max(apiErr.RetryAfterSeconds, 1), 30)
		if sleepErr := sleepCtx(wait, time.Duration(seconds)*a.opts.BusyRetryUnit); sleepErr != nil {
			if ctx.Err() == nil {
				return resp, apiErr
			}
			return resp, sleepErr
		}
	}
}

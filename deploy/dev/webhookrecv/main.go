// Command webhookrecv is the webhook receiver of the Phase 3 end-to-end script
// (deploy/dev/e2e-p3.sh). It has two modes.
//
// Serve, the default, takes HTTPS POSTs and records every one as a file under
// -dir, with the path it came to and the status it was answered with:
//
//	webhookrecv -dir D -tls-cert F -tls-key F [-listen A] [-addr-file F]
//
// /hook and /rotate answer 204. /flaky answers 500 to the first two requests
// of each delivery id and 204 from the third on.
//
// Check looks under -dir for deliveries of -event about -sandbox that came to
// -path (default /hook) and verifies them with the secret in -secret-file: the
// signature, and every delivery header present under both the X-Ascii- and the
// X-Bbraft- prefix with the same value:
//
//	webhookrecv -check -dir D -secret-file F -event E -sandbox ID [-path P]
//
// It exits 0 when at least one arrived and all of them verify, 3 when none has
// arrived and 1 otherwise.
//
// With -retried the check also wants the history /flaky produces: one delivery
// id, the statuses 500, 500, 204, and attempt numbers that grow from 1 and end
// at 3 or more. A history that is right so far but not complete exits 3.
//
// The secret is read from a file only. Neither it nor a signature is ever
// printed or logged.
package main

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	// maxBody bounds one recorded delivery body.
	maxBody = 1 << 20
	// maxSkew is how far a delivery's signed timestamp may be from the time it
	// was received.
	maxSkew = 5 * time.Minute
	// userAgent is the User-Agent the server sends deliveries with.
	userAgent = "bbraft-webhooks"
	// exitNone is the exit status of a check that found no delivery, or a
	// retry history that is not complete yet.
	exitNone = 3
	// flakyFailures is how many requests of one delivery id /flaky refuses.
	flakyFailures = 2
)

// headerPrefixes are the two families every delivery header is sent under.
var headerPrefixes = [...]string{"X-Ascii-", "X-Bbraft-"}

// retriedStatuses is what a complete history on /flaky was answered with.
var retriedStatuses = [...]int{http.StatusInternalServerError, http.StatusInternalServerError, http.StatusNoContent}

var (
	// errNone reports that no delivery matched a check.
	errNone = errors.New("no matching delivery yet")
	// errUnfinished reports a retry history that is right so far.
	errUnfinished = errors.New("the delivery is not through yet")
)

// query selects recorded deliveries.
type query struct {
	path      string
	eventType string
	sandboxID string
	retried   bool // also check the history /flaky produces
}

func main() {
	dir := flag.String("dir", "", "directory deliveries are recorded in (required)")
	listen := flag.String("listen", "127.0.0.1:0", "TCP address to accept deliveries on")
	addrFile := flag.String("addr-file", "", "file to write the bound address to (optional)")
	cert := flag.String("tls-cert", "", "TLS certificate file")
	key := flag.String("tls-key", "", "TLS key file")
	doCheck := flag.Bool("check", false, "verify recorded deliveries instead of serving")
	secretFile := flag.String("secret-file", "", "file holding the webhook secret (-check)")
	event := flag.String("event", "", "event type to look for (-check)")
	sandbox := flag.String("sandbox", "", "sandbox id to look for (-check)")
	path := flag.String("path", "/hook", "request path to look for (-check)")
	retried := flag.Bool("retried", false, "want one delivery answered 500, 500, 204 (-check)")
	flag.Parse()
	if *dir == "" {
		fmt.Fprintln(os.Stderr, "webhookrecv: -dir is required")
		os.Exit(2)
	}
	if *doCheck {
		if *secretFile == "" || *event == "" || *sandbox == "" {
			fmt.Fprintln(os.Stderr, "webhookrecv: -check needs -secret-file, -event and -sandbox")
			os.Exit(2)
		}
		os.Exit(runCheck(os.Stdout, os.Stderr, *dir, *secretFile, query{
			path: *path, eventType: *event, sandboxID: *sandbox, retried: *retried,
		}))
	}
	if *cert == "" || *key == "" {
		fmt.Fprintln(os.Stderr, "webhookrecv: -tls-cert and -tls-key are required")
		os.Exit(2)
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	if err := serve(ctx, log, *dir, *listen, *addrFile, *cert, *key); err != nil {
		log.Error("webhookrecv failed", "err", err)
		os.Exit(1)
	}
}

// serve records deliveries until ctx is done.
func serve(ctx context.Context, log *slog.Logger, dir, listen, addrFile, cert, key string) error {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return fmt.Errorf("webhookrecv: open -dir: %w", err)
	}
	defer root.Close()
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", listen)
	if err != nil {
		return fmt.Errorf("webhookrecv: listen %s: %w", listen, err)
	}
	defer ln.Close()
	if addrFile != "" {
		if err := os.WriteFile(addrFile, []byte(ln.Addr().String()+"\n"), 0o600); err != nil {
			return fmt.Errorf("webhookrecv: addr file: %w", err)
		}
	}
	srv := &http.Server{
		Handler:           newRecorder(root, log).mux(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
	}
	stopShutdown := context.AfterFunc(ctx, func() {
		shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	})
	defer stopShutdown()
	log.Info("webhookrecv listening", "listen", ln.Addr().String())
	if err := srv.ServeTLS(ln, cert, key); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("webhookrecv: serve: %w", err)
	}
	return nil
}

// delivery is one recorded request.
type delivery struct {
	Received time.Time   `json:"received"`
	Path     string      `json:"path"`
	Status   int         `json:"status"` // what it was answered with
	Header   http.Header `json:"header"`
	Body     []byte      `json:"body"`
}

// recorder writes each delivery to its own file under root.
type recorder struct {
	root *os.Root
	log  *slog.Logger
	seq  atomic.Int64

	mu   sync.Mutex
	seen map[string]int // requests to /flaky by delivery id
}

func newRecorder(root *os.Root, log *slog.Logger) *recorder {
	return &recorder{root: root, log: log, seen: map[string]int{}}
}

func (rec *recorder) mux() *http.ServeMux {
	ok := func(http.Header) int { return http.StatusNoContent }
	mux := http.NewServeMux()
	mux.HandleFunc("POST /hook", rec.handle(ok))
	mux.HandleFunc("POST /rotate", rec.handle(ok))
	mux.HandleFunc("POST /flaky", rec.handle(rec.flakyStatus))
	return mux
}

// flakyStatus refuses the first flakyFailures requests of each delivery id.
func (rec *recorder) flakyStatus(h http.Header) int {
	id := h.Get(headerPrefixes[0] + "Delivery")
	rec.mu.Lock()
	defer rec.mu.Unlock()
	rec.seen[id]++
	if rec.seen[id] <= flakyFailures {
		return http.StatusInternalServerError
	}
	return http.StatusNoContent
}

// handle records each request together with the status it answers.
func (rec *recorder) handle(status func(http.Header) int) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
		if err != nil {
			http.Error(w, "unreadable body", http.StatusBadRequest)
			return
		}
		d := delivery{Received: time.Now().UTC(), Path: r.URL.Path, Status: status(r.Header), Header: r.Header, Body: body}
		if err := rec.record(d); err != nil {
			rec.log.Error("record failed", "err", err)
			http.Error(w, "not recorded", http.StatusInternalServerError)
			return
		}
		rec.log.Info("delivery recorded", "path", d.Path, "status", d.Status,
			"event", r.Header.Get("X-Bbraft-Event"), "bytes", len(body))
		w.WriteHeader(d.Status)
	}
}

// record writes d under a temporary name and renames it, so a check never reads
// half a file.
func (rec *recorder) record(d delivery) error {
	data, err := json.Marshal(d)
	if err != nil {
		return fmt.Errorf("webhookrecv: encode delivery: %w", err)
	}
	name := fmt.Sprintf("delivery-%06d.json", rec.seq.Add(1))
	if err := rec.root.WriteFile("."+name, data, 0o600); err != nil {
		return fmt.Errorf("webhookrecv: write delivery: %w", err)
	}
	if err := rec.root.Rename("."+name, name); err != nil {
		return fmt.Errorf("webhookrecv: publish delivery: %w", err)
	}
	return nil
}

// event is the part of a delivery body a check reads.
type event struct {
	ID   string `json:"id"`
	Type string `json:"type"`
	Data struct {
		Sandbox struct {
			ID string `json:"id"`
		} `json:"sandbox"`
		State  string  `json:"state"`
		Reason *string `json:"reason"`
	} `json:"data"`
}

// runCheck is the -check mode; it returns the exit status.
func runCheck(stdout, stderr io.Writer, dir, secretFile string, q query) int {
	raw, err := os.ReadFile(secretFile)
	if err != nil {
		fmt.Fprintf(stderr, "webhookrecv: read secret file: %v\n", err)
		return 1
	}
	secret := strings.TrimSpace(string(raw))
	if secret == "" {
		fmt.Fprintln(stderr, "webhookrecv: the secret file is empty")
		return 1
	}
	lines, err := check(dir, secret, q)
	if errors.Is(err, errNone) || errors.Is(err, errUnfinished) {
		fmt.Fprintf(stderr, "webhookrecv: %v: %s for %s on %s\n", err, q.eventType, q.sandboxID, q.path)
		return exitNone
	}
	if err != nil {
		fmt.Fprintf(stderr, "webhookrecv: %v\n", err)
		return 1
	}
	for _, line := range lines {
		fmt.Fprintln(stdout, line)
	}
	return 0
}

// verified is a recorded delivery that passed verify.
type verified struct {
	id      string
	attempt int
	status  int
}

// check verifies every recorded delivery q selects, in the order they came,
// and describes each in one line. It returns errNone when there is none.
func check(dir, secret string, q query) ([]string, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, fmt.Errorf("open -dir: %w", err)
	}
	defer root.Close()
	names, err := fs.Glob(root.FS(), "delivery-*.json")
	if err != nil {
		return nil, fmt.Errorf("list deliveries: %w", err)
	}
	slices.Sort(names)
	var (
		lines []string
		got   []verified
	)
	for _, name := range names {
		data, err := root.ReadFile(name)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", name, err)
		}
		var d delivery
		if err := json.Unmarshal(data, &d); err != nil {
			return nil, fmt.Errorf("decode %s: %w", name, err)
		}
		if d.Path != q.path {
			continue
		}
		var e event
		if err := json.Unmarshal(d.Body, &e); err != nil {
			return nil, fmt.Errorf("%s: the body is not a webhook event: %w", name, err)
		}
		if e.Type != q.eventType || e.Data.Sandbox.ID != q.sandboxID {
			continue
		}
		attempt, err := verify(d, e, secret)
		if err != nil {
			return nil, fmt.Errorf("%s (%s): %w", name, q.eventType, err)
		}
		reason := ""
		if e.Data.Reason != nil {
			reason = *e.Data.Reason
		}
		got = append(got, verified{id: e.ID, attempt: attempt, status: d.Status})
		lines = append(lines, fmt.Sprintf("verified event=%s sandbox=%s attempt=%d state=%s reason=%s id=%s status=%d",
			e.Type, q.sandboxID, attempt, e.Data.State, reason, e.ID, d.Status))
	}
	if len(lines) == 0 {
		return nil, errNone
	}
	if q.retried {
		if err := checkRetried(got); err != nil {
			return nil, err
		}
	}
	return lines, nil
}

// checkRetried wants one delivery id, the statuses of retriedStatuses and
// attempt numbers that grow from 1 and end at len(retriedStatuses) or more. It
// returns errUnfinished for the beginning of such a history.
func checkRetried(got []verified) error {
	for i, v := range got {
		switch {
		case v.id != got[0].id:
			return fmt.Errorf("request %d has delivery id %s, the first has %s", i+1, v.id, got[0].id)
		case i >= len(retriedStatuses):
			return fmt.Errorf("request %d came after the delivery was accepted", i+1)
		case v.status != retriedStatuses[i]:
			return fmt.Errorf("request %d was answered %d, want %d", i+1, v.status, retriedStatuses[i])
		case i == 0 && v.attempt != 1:
			return fmt.Errorf("the first request is attempt %d", v.attempt)
		case i > 0 && v.attempt <= got[i-1].attempt:
			return fmt.Errorf("request %d is attempt %d, after attempt %d", i+1, v.attempt, got[i-1].attempt)
		}
	}
	if len(got) < len(retriedStatuses) {
		return errUnfinished
	}
	return nil
}

// verify checks one delivery's headers and signature and returns its attempt
// number.
func verify(d delivery, e event, secret string) (int, error) {
	if got := d.Header.Get("Content-Type"); got != "application/json" {
		return 0, fmt.Errorf("Content-Type is %q", got)
	}
	if got := d.Header.Get("User-Agent"); got != userAgent {
		return 0, fmt.Errorf("User-Agent is %q", got)
	}
	values := map[string]string{}
	for _, name := range []string{"Event", "Delivery", "Timestamp", "Signature", "Attempt"} {
		first := d.Header.Get(headerPrefixes[0] + name)
		for _, prefix := range headerPrefixes {
			switch got := d.Header.Get(prefix + name); {
			case got == "":
				return 0, fmt.Errorf("header %s%s is missing", prefix, name)
			case got != first:
				return 0, fmt.Errorf("the two %s headers differ", name)
			}
		}
		values[name] = first
	}
	if values["Event"] != e.Type {
		return 0, errors.New("the Event header does not match the body type")
	}
	if values["Delivery"] != e.ID {
		return 0, errors.New("the Delivery header does not match the body id")
	}
	ts, err := strconv.ParseInt(values["Timestamp"], 10, 64)
	if err != nil {
		return 0, errors.New("the Timestamp header is not unix seconds")
	}
	if skew := d.Received.Sub(time.Unix(ts, 0)).Abs(); skew > maxSkew {
		return 0, fmt.Errorf("the timestamp is %s from the time of receipt", skew.Round(time.Second))
	}
	attempt, err := strconv.Atoi(values["Attempt"])
	if err != nil || attempt < 1 {
		return 0, errors.New("the Attempt header is not a positive number")
	}
	if !hmac.Equal([]byte(values["Signature"]), []byte(sign(secret, e.ID, ts, d.Body))) {
		return 0, errors.New("the signature does not verify")
	}
	return attempt, nil
}

// sign is the signature of one delivery as a receiver computes it: "v1=" and
// the hex HMAC-SHA256, keyed with the whole secret, of the delivery id, ".",
// the timestamp, "." and the body. It is written here independently of the
// server's.
func sign(secret, deliveryID string, ts int64, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	fmt.Fprintf(mac, "%s.%d.", deliveryID, ts)
	mac.Write(body)
	return "v1=" + hex.EncodeToString(mac.Sum(nil))
}

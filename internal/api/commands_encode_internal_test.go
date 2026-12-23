package api

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// encodeTestHandler is a handler whose answers are cut into pieces of piece
// raw bytes.
func encodeTestHandler(t *testing.T, piece int) *commandsHandler {
	t.Helper()
	h, err := newCommandsHandler(CommandsOptions{
		Lookup:  encodeTestLookup{},
		Clients: func(string) (nodev1.NodeClient, func() error, error) { return nil, nil, nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	h.answerPiece = piece
	return h
}

type encodeTestLookup struct{}

func (encodeTestLookup) TargetLookup(context.Context, string, string) (CommandTarget, error) {
	return CommandTarget{}, ErrCommandTargetNotFound
}

// encodeTestBuffer fills a buffer drawing on a budget with the given floor and
// chunk, writing data in writes of step bytes.
func encodeTestBuffer(limit, floor, chunk, step int, data []byte) *commandCappedBuffer {
	budget := NewCommandMemoryBudget(1<<30, nil)
	budget.floor, budget.chunk = floor, chunk
	buf := newCommandCappedBuffer(limit, budget.lease(budgetTestOwner(1)))
	for i := 0; i < len(data); i += step {
		buf.Write(data[i:min(len(data), i+step)])
	}
	return buf
}

// encodeTestWant is what the answer's text of a stream must be: the kept bytes,
// a partial rune dropped when the output was cut, invalid runs replaced.
func encodeTestWant(data []byte, limit int) string {
	cut := len(data) > limit
	kept := data[:min(len(data), limit)]
	if cut {
		kept = trimIncompleteRune(kept)
	}
	return strings.ToValidUTF8(string(kept), "�")
}

// encodeTestAnswer writes the answer and returns the body and the status.
func encodeTestAnswer(t *testing.T, piece, floor, chunk, limit int, stdout, stderr []byte, writeStep int) (string, string) {
	t.Helper()
	h := encodeTestHandler(t, piece)
	out := encodeTestBuffer(limit, floor, chunk, writeStep, stdout)
	errOut := encodeTestBuffer(limit, floor, chunk, writeStep, stderr)
	response := encodeTestResponse(out, errOut)
	recorder := httptest.NewRecorder()
	h.writeCommandAnswer(recorder, httptest.NewRequest(http.MethodPost, "/", nil), response, out, errOut)
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d", recorder.Code)
	}
	want := response
	want.Stdout = encodeTestWant(stdout, limit)
	want.Stderr = encodeTestWant(stderr, limit)
	wantJSON, err := json.Marshal(want)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return recorder.Body.String(), string(wantJSON)
}

// encodeTestResponse is a response with every optional member set and text
// that looks like the place where the streams go.
func encodeTestResponse(stdout, stderr *commandCappedBuffer) CommandResponse {
	started := time.Date(2026, 12, 14, 10, 0, 0, 123456789, time.UTC)
	finished := started.Add(1500 * time.Millisecond)
	exitCode := 3
	response := NewCommandResponse(false, &exitCode, "", "", true)
	response.CommandID = "cmd_test0001"
	response.Signal = new(`SIG"stdout":"","stderr":""`)
	response.OOMKilled = new(true)
	response.Cwd = `/tmp/"stdout":"","stderr":""   é`
	response.StartedAt = &started
	response.FinishedAt = &finished
	if stdout.truncated {
		response.StdoutTruncated = new(true)
	}
	if stderr.truncated {
		response.StderrTruncated = new(true)
	}
	return response
}

func TestCommandAnswerEncodingTable(t *testing.T) {
	// Pieces of 4 to 9 bytes, so that a boundary falls on every offset of the
	// runes below, and a floor and chunk that do not line up with them.
	const (
		two   = "é"          // C3 A9
		three = "€"          // E2 82 AC
		four  = "\U0001F600" // F0 9F 98 80
		line  = " "
		bad   = "\xff"
	)
	cases := []struct {
		name           string
		stdout, stderr string
		limit          int
	}{
		{"both empty", "", "", 100},
		{"plain", "hello\nworld", "warn", 100},
		{"escapes", "tab\there \"quoted\" back\\slash \x00\x01\x1f \x7f </script> & ", "\r\n", 100},
		{"u2028 and u2029", "a" + line + "b c", line, 100},
		{"runes across boundaries", strings.Repeat(two+three+four, 9), strings.Repeat(four+two, 7), 1000},
		{"runes at every offset", "a" + strings.Repeat(three, 8) + "bb" + strings.Repeat(four, 5) + "ccc" + strings.Repeat(two, 5), "", 1000},
		{"one invalid byte", bad, bad, 100},
		{"invalid run across a boundary", strings.Repeat(bad, 23), strings.Repeat(bad, 3) + "a" + strings.Repeat(bad, 9), 100},
		{"invalid run then valid", "abc" + strings.Repeat(bad, 11) + two + strings.Repeat(bad, 6) + "z", "", 100},
		// The carry: a lead byte at the end of a piece that the next bytes
		// show to be invalid. They are one run with the invalid bytes before
		// and after them.
		{"carry invalid, run before", "abc" + bad + "\xe2\x82" + "A", "", 100},
		{"carry invalid, run after", "abcd" + "\xe2\x82" + bad + "\xf0" + "A", "", 100},
		{"carry invalid, run both sides", strings.Repeat("ab"+bad+"\xe2\x82"+bad+"\xf0\x9f"+bad+"Q", 4), "", 200},
		{"carry invalid, lead then lead", strings.Repeat("a\xf0\x9f\x98\xe2\x82\xf0", 6) + "z", "", 200},
		{"carry then real rune", "ab" + "\xe2" + three + "\xf0\x9f" + four + "\xc3" + two, "", 100},
		{"real U+FFFD between runs", bad + "�" + bad + bad + "��" + bad, "", 100},
		{"control and invalid", "\x01" + bad + "\x02" + bad + bad + "\x03", "\x01\x01", 100},
		// A cut inside a rune: the partial rune goes, the rest stays.
		{"cut inside a three byte rune", "abcd" + three + three, "ab" + four, 6},
		{"cut inside a four byte rune", "abc" + four + four, "a" + four, 6},
		{"cut after invalid", "ab" + bad + bad + bad + "cd", bad + bad + bad, 5},
		{"cut leaves a lone lead byte", "abc" + bad + "\xe2", "\xe2\x82", 5},
		{"uncut ends in a partial rune", "ab\xe2\x82", "ab\xf0\x9f\x98", 100},
	}
	for _, c := range cases {
		for piece := 4; piece <= 9; piece++ {
			for _, geometry := range []struct{ floor, chunk, step int }{{3, 5, 1}, {16, 7, 3}, {64, 128, 100}} {
				name := fmt.Sprintf("%s/piece=%d/floor=%d,chunk=%d", c.name, piece, geometry.floor, geometry.chunk)
				t.Run(name, func(t *testing.T) {
					got, want := encodeTestAnswer(t, piece, geometry.floor, geometry.chunk, c.limit,
						[]byte(c.stdout), []byte(c.stderr), geometry.step)
					if got != want {
						t.Fatalf("answer differs\n got: %q\nwant: %q", got, want)
					}
					if !utf8.ValidString(got) {
						t.Fatalf("answer is not valid UTF-8: %q", got)
					}
				})
			}
		}
	}
}

// TestCommandAnswerWritesAreBounded checks that no Write to the client carries
// more than a piece of raw output and that each is made of whole characters.
func TestCommandAnswerWritesAreBounded(t *testing.T) {
	const piece = 64 << 10
	data := []byte(strings.Repeat("0123456789abcdé", 40000)) // about 640 KiB
	h := encodeTestHandler(t, piece)
	out := encodeTestBuffer(1<<20, commandStreamFloor, commandOutputChunk, 1000, data)
	errOut := encodeTestBuffer(1<<20, commandStreamFloor, commandOutputChunk, 1000, nil)
	rec := &encodeTestWrites{ResponseRecorder: httptest.NewRecorder()}
	h.writeCommandAnswer(rec, httptest.NewRequest(http.MethodPost, "/", nil), encodeTestResponse(out, errOut), out, errOut)
	if len(rec.sizes) < 10 {
		t.Fatalf("answer went out in %d writes, want pieces", len(rec.sizes))
	}
	for i, n := range rec.sizes {
		if n > piece {
			t.Errorf("write %d carries %d bytes, more than a piece of %d", i, n, piece)
		}
	}
}

type encodeTestWrites struct {
	*httptest.ResponseRecorder
	sizes []int
}

func (w *encodeTestWrites) Write(p []byte) (int, error) {
	w.sizes = append(w.sizes, len(p))
	return w.ResponseRecorder.Write(p)
}

func TestSplitCommandAnswer(t *testing.T) {
	good := `{"ok":true,"stdout":"","stderr":"","timedOut":false}`
	head, mid, tail, err := splitCommandAnswer([]byte(good))
	if err != nil {
		t.Fatal(err)
	}
	if got := string(head) + "OUT" + string(mid) + "ERR" + string(tail); got != `{"ok":true,"stdout":"OUT","stderr":"ERR","timedOut":false}` {
		t.Fatalf("joined = %s", got)
	}
	for name, envelope := range map[string]string{
		"missing":   `{"ok":true,"stdout":"x","stderr":""}`,
		"reordered": `{"stderr":"","stdout":""}`,
		"twice":     `{"stdout":"","stderr":"","stdout":"","stderr":""}`,
		"empty":     ``,
	} {
		if _, _, _, err := splitCommandAnswer([]byte(envelope)); err == nil {
			t.Errorf("%s: no error for %s", name, envelope)
		}
	}
}

// TestCommandResponseShape keeps the envelope's split point true: when a member
// is added between stdout and stderr, or they are renamed, this fails and the
// split in splitCommandAnswer must be revisited.
func TestCommandResponseShape(t *testing.T) {
	envelope, err := json.Marshal(NewCommandResponse(true, new(0), "", "", false))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := splitCommandAnswer(envelope); err != nil {
		t.Fatalf("the response no longer has its streams side by side: %v\n%s", err, envelope)
	}
}

func FuzzCommandAnswerEncoding(f *testing.F) {
	seeds := [][]byte{
		nil,
		[]byte("hello"),
		[]byte("\xff\xe2\x82A"),
		[]byte("abc\xff\xe2\x82\xffA"),
		[]byte("ab\xe2\x82\xac\xf0\x9f\x98\x80\xc3\xa9\xe2\x80\xa8\x01"),
		[]byte("\xf0\x9f\x98\xf0\x9f\x98\xf0\x9f\x98\x80"),
		[]byte("\xe2\x82\xff\xff\xe2\x82\xff\xe2\xe2"),
	}
	for _, s := range seeds {
		f.Add(s, s, uint8(4), uint8(3), uint8(5), uint8(200))
		f.Add(s, []byte("x"), uint8(7), uint8(16), uint8(7), uint8(5))
	}
	f.Fuzz(func(t *testing.T, stdout, stderr []byte, piece, floor, chunk, limit uint8) {
		p := 4 + int(piece)%12
		fl := 1 + int(floor)%40
		ch := 1 + int(chunk)%40
		lim := 1 + int(limit)
		got, want := encodeTestAnswer(t, p, fl, ch, lim, stdout, stderr, 1+int(chunk)%9)
		if got != want {
			t.Fatalf("answer differs (piece %d floor %d chunk %d limit %d)\n got: %q\nwant: %q", p, fl, ch, lim, got, want)
		}
	})
}

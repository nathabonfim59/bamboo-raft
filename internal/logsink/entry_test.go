package logsink

import (
	"bytes"
	"compress/gzip"
	"io"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

func TestNew(t *testing.T) {
	tests := []struct {
		name string
		cfg  Config
		ok   bool
		want string // endpoint
	}{
		{"plain", Config{URL: "http://logs.example.test:3100"}, true, "http://logs.example.test:3100/loki/api/v1/push"},
		{"trailing slash", Config{URL: "https://logs.example.test/"}, true, "https://logs.example.test/loki/api/v1/push"},
		{"prefix", Config{URL: "https://logs.example.test/loki-proxy/"}, true, "https://logs.example.test/loki-proxy/loki/api/v1/push"},
		{"credentials stripped", Config{URL: "http://user:planted-pass@logs.example.test"}, true, "http://logs.example.test/loki/api/v1/push"},
		{"empty", Config{}, false, ""},
		{"no scheme", Config{URL: "logs.example.test:3100"}, false, ""},
		{"ftp", Config{URL: "ftp://user:planted-pass@logs.example.test"}, false, ""},
		{"no host", Config{URL: "http://"}, false, ""},
		{"query", Config{URL: "http://logs.example.test/?x=1"}, false, ""},
		{"bad port with credentials", Config{URL: "http://user:planted-pass@logs.example.test:port"}, false, ""},
		{"tenant with newline", Config{URL: "http://logs.example.test", TenantID: "a\nb"}, false, ""},
		{"tenant with space", Config{URL: "http://logs.example.test", TenantID: "team a"}, false, ""},
		{"tenant not ascii", Config{URL: "http://logs.example.test", TenantID: "équipe"}, false, ""},
		{"tenant ok", Config{URL: "http://logs.example.test", TenantID: "team-a_1"}, true, "http://logs.example.test/loki/api/v1/push"},
		{"negative timeout", Config{URL: "http://logs.example.test", Timeout: -time.Second}, false, ""},
		{"negative shutdown timeout", Config{URL: "http://logs.example.test", ShutdownTimeout: -time.Second}, false, ""},
		{"negative queue", Config{URL: "http://logs.example.test", MaxQueueBytes: -1}, false, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s, err := New(tt.cfg)
			if tt.ok != (err == nil) {
				t.Fatalf("New error = %v, want ok=%v", err, tt.ok)
			}
			if err != nil {
				if strings.Contains(err.Error(), "planted-pass") {
					t.Fatalf("error leaks the password: %v", err)
				}
				return
			}
			if s.endpoint != tt.want {
				t.Fatalf("endpoint = %q, want %q", s.endpoint, tt.want)
			}
			if strings.Contains(s.endpoint, "planted-pass") || strings.Contains(s.target, "planted-pass") {
				t.Fatal("endpoint or target holds the password")
			}
		})
	}
}

func TestNormalize(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	long3 := strings.Repeat("€", 100_000) // 300000 bytes, three per rune
	tests := []struct {
		name       string
		in         Entry
		wantLabels []kv
		wantMeta   []kv
		check      func(t *testing.T, it item)
	}{
		{
			name:       "plain",
			in:         Entry{Labels: map[string]string{"b": "2", "a": "1"}, Meta: map[string]string{"z": "9", "y": "8"}, Line: "hello"},
			wantLabels: []kv{{"a", "1"}, {"b", "2"}},
			wantMeta:   []kv{{"y", "8"}, {"z", "9"}},
		},
		{
			name:       "no labels gets the fallback",
			in:         Entry{Line: "x"},
			wantLabels: []kv{{"job", "bbraft"}},
		},
		{
			name:       "only unusable labels gets the fallback",
			in:         Entry{Labels: map[string]string{"": "v", "empty": ""}, Line: "x"},
			wantLabels: []kv{{"job", "bbraft"}},
		},
		{
			name:       "names repaired",
			in:         Entry{Labels: map[string]string{"9lives": "a", "with-dash.dot": "b", "ünï": "c"}, Meta: map[string]string{"command id": "1"}, Line: "x"},
			wantLabels: []kv{{"_9lives", "a"}, {"__n__", "c"}, {"with_dash_dot", "b"}},
			wantMeta:   []kv{{"command_id", "1"}},
		},
		{
			name:       "names that collide keep one",
			in:         Entry{Labels: map[string]string{"a-b": "1", "a.b": "2"}, Line: "x"},
			wantLabels: []kv{{"a_b", "1"}},
		},
		{
			name:       "invalid utf8 in everything",
			in:         Entry{Labels: map[string]string{"k": "a\xffb"}, Meta: map[string]string{"m": "\xc3"}, Line: "l\xe2\x82"},
			wantLabels: []kv{{"k", "a�b"}},
			wantMeta:   []kv{{"m", "�"}},
			check: func(t *testing.T, it item) {
				if it.line != "l�" {
					t.Fatalf("line = %q", it.line)
				}
			},
		},
		{
			name:       "long line cut on a rune boundary",
			in:         Entry{Labels: map[string]string{"k": "v"}, Line: long3},
			wantLabels: []kv{{"k", "v"}},
			check: func(t *testing.T, it item) {
				if len(it.line) > MaxLineBytes || !utf8.ValidString(it.line) || !strings.HasPrefix(long3, it.line) {
					t.Fatalf("line len %d valid %v", len(it.line), utf8.ValidString(it.line))
				}
				if len(it.line) < MaxLineBytes-utf8.UTFMax {
					t.Fatalf("cut too early: %d", len(it.line))
				}
			},
		},
		{
			name:       "long value cut",
			in:         Entry{Labels: map[string]string{"k": strings.Repeat("é", 2000)}, Line: "x"},
			wantLabels: nil, // checked below
			check: func(t *testing.T, it item) {
				if v := it.labels[0].v; len(v) > maxValueLen || !utf8.ValidString(v) {
					t.Fatalf("label value len %d", len(v))
				}
			},
		},
		{
			name: "zero time is the push time",
			in:   Entry{Labels: map[string]string{"k": "v"}, Line: "x"},
			check: func(t *testing.T, it item) {
				if it.ts != now.UnixNano() {
					t.Fatalf("ts = %d", it.ts)
				}
			},
			wantLabels: []kv{{"k", "v"}},
		},
		{
			name: "given time kept",
			in:   Entry{Time: time.Unix(5, 7), Labels: map[string]string{"k": "v"}, Line: "x"},
			check: func(t *testing.T, it item) {
				if it.ts != 5_000_000_007 {
					t.Fatalf("ts = %d", it.ts)
				}
			},
			wantLabels: []kv{{"k", "v"}},
		},
		{
			name: "unrepresentable time is the push time",
			in:   Entry{Time: time.Date(1900, 1, 1, 0, 0, 0, 0, time.UTC), Labels: map[string]string{"k": "v"}, Line: "x"},
			check: func(t *testing.T, it item) {
				if it.ts != now.UnixNano() {
					t.Fatalf("ts = %d", it.ts)
				}
			},
			wantLabels: []kv{{"k", "v"}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var lc labelCache
			it := normalize(tt.in, now, &lc)
			if tt.wantLabels != nil && !slices.Equal(it.labels, tt.wantLabels) {
				t.Fatalf("labels = %v, want %v", it.labels, tt.wantLabels)
			}
			if tt.wantMeta != nil && !slices.Equal(it.meta, tt.wantMeta) {
				t.Fatalf("meta = %v, want %v", it.meta, tt.wantMeta)
			}
			if len(it.labels) == 0 {
				t.Fatal("no label")
			}
			for _, l := range it.labels {
				if !testNameRE.MatchString(l.k) {
					t.Fatalf("bad label name %q", l.k)
				}
			}
			if tt.check != nil {
				tt.check(t, it)
			}
		})
	}
}

func TestNormalizeCaps(t *testing.T) {
	labels, meta := map[string]string{}, map[string]string{}
	for i := range 100 {
		labels["l"+strconv.Itoa(i)] = "v"
		meta["m"+strconv.Itoa(i)] = "v"
	}
	var lc labelCache
	it := normalize(Entry{Labels: labels, Meta: meta, Line: "x"}, time.Unix(1, 0), &lc)
	if len(it.labels) != maxLabels || len(it.meta) != maxMeta {
		t.Fatalf("labels %d meta %d", len(it.labels), len(it.meta))
	}
}

func TestOutputEntries(t *testing.T) {
	at := time.Unix(1_800_000_000, 0)
	long := strings.Repeat("a", MaxOutputEntryBytes*2+10)
	euro := strings.Repeat("€", MaxOutputEntryBytes) // 3 bytes each
	tests := []struct {
		name    string
		offset  uint64
		data    string
		lines   []string
		offsets []uint64
	}{
		{"empty", 0, "", nil, nil},
		{"one line no newline", 10, "abc", []string{"abc"}, []uint64{10}},
		{"newline ends the line", 0, "a\nbb\n", []string{"a", "bb"}, []uint64{0, 2}},
		{"empty lines are entries", 5, "\n\nx", []string{"", "", "x"}, []uint64{5, 6, 7}},
		{"carriage return is kept", 0, "a\r\nb", []string{"a\r", "b"}, []uint64{0, 3}},
		{"long line split", 0, long,
			[]string{long[:MaxOutputEntryBytes], long[MaxOutputEntryBytes : 2*MaxOutputEntryBytes], long[2*MaxOutputEntryBytes:]},
			[]uint64{0, MaxOutputEntryBytes, 2 * MaxOutputEntryBytes}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			es := OutputEntries(OutputChunk{
				Labels: map[string]string{"service_name": "x"}, Meta: map[string]string{"sandbox_id": "bx_1"},
				CommandID: "cmd1", Stream: "stdout", Offset: tt.offset, Data: []byte(tt.data), At: at,
			})
			if len(es) != len(tt.lines) {
				t.Fatalf("%d entries, want %d", len(es), len(tt.lines))
			}
			for i, e := range es {
				if e.Line != tt.lines[i] {
					t.Fatalf("entry %d line mismatch", i)
				}
				if e.Meta["offset"] != strconv.FormatUint(tt.offsets[i], 10) || e.Meta["command_id"] != "cmd1" ||
					e.Meta["stream"] != "stdout" || e.Meta["sandbox_id"] != "bx_1" {
					t.Fatalf("entry %d meta = %v", i, e.Meta)
				}
				if !e.Time.Equal(at) {
					t.Fatalf("entry %d time", i)
				}
			}
		})
	}

	t.Run("split keeps runes whole and covers every byte", func(t *testing.T) {
		es := OutputEntries(OutputChunk{CommandID: "c", Stream: "stderr", Data: []byte(euro)})
		var got strings.Builder
		for _, e := range es {
			if !utf8.ValidString(e.Line) || len(e.Line) > MaxOutputEntryBytes {
				t.Fatalf("piece of %d bytes, valid %v", len(e.Line), utf8.ValidString(e.Line))
			}
			got.WriteString(e.Line)
		}
		if got.String() != euro || len(es) < 3 {
			t.Fatalf("pieces %d, reassembled equal %v", len(es), got.String() == euro)
		}
	})

	t.Run("every piece survives the worst replacement", func(t *testing.T) {
		// "\xffa" doubles in size when invalid bytes are replaced.
		data := bytes.Repeat([]byte("\xffa"), MaxOutputEntryBytes)
		for _, e := range OutputEntries(OutputChunk{CommandID: "c", Stream: "stdout", Data: data}) {
			var lc labelCache
			it := normalize(e, time.Unix(1, 0), &lc)
			if len(it.line) > MaxLineBytes {
				t.Fatalf("line grew to %d", len(it.line))
			}
		}
	})

	t.Run("a repeated chunk gives equal entries", func(t *testing.T) {
		c := OutputChunk{CommandID: "c", Stream: "stdout", Offset: 7, Data: []byte("a\na\n"), At: at}
		a, b := OutputEntries(c), OutputEntries(c)
		if len(a) != 2 || a[0].Meta["offset"] == a[1].Meta["offset"] {
			t.Fatalf("equal lines must differ in offset: %v", a)
		}
		for i := range a {
			var l1, l2 labelCache
			x, y := normalize(a[i], at, &l1), normalize(b[i], at, &l2)
			if x.line != y.line || x.ts != y.ts || !slices.Equal(x.meta, y.meta) {
				t.Fatal("repeated chunk differs")
			}
		}
	})
}

func gunzip(t *testing.T, b []byte) string {
	t.Helper()
	zr, err := gzip.NewReader(bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	raw, err := io.ReadAll(zr)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func TestEncode(t *testing.T) {
	var lc labelCache
	now := time.Unix(1, 0)
	items := []item{
		normalize(Entry{Time: time.Unix(0, 1_700_000_000_000_000_001), Labels: map[string]string{"a": "1"}, Meta: map[string]string{"m": "x"}, Line: "one \"q\" \x01"}, now, &lc),
		normalize(Entry{Time: time.Unix(0, 1_700_000_000_000_000_002), Labels: map[string]string{"b": "2"}, Line: "two"}, now, &lc),
		normalize(Entry{Time: time.Unix(0, 1_700_000_000_000_000_003), Labels: map[string]string{"a": "1"}, Line: "three"}, now, &lc),
	}
	body, err := encode(items)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"streams":[{"stream":{"a":"1"},"values":[["1700000000000000001","one \"q\" \u0001",{"m":"x"}],["1700000000000000003","three"]]},{"stream":{"b":"2"},"values":[["1700000000000000002","two"]]}]}`
	if got := strings.TrimSuffix(gunzip(t, body), "\n"); got != want {
		t.Fatalf("body =\n%s\nwant\n%s", got, want)
	}
}

func TestParseRetryAfter(t *testing.T) {
	now := time.Unix(1_800_000_000, 0).UTC()
	tests := []struct {
		in   string
		want time.Duration
	}{
		{"", 0},
		{"0", 0},
		{"7", 7 * time.Second},
		{" 30 ", 30 * time.Second},
		{"99999", retryAfterMax},
		{"-5", 0},
		{"soon", 0},
		{now.Add(90 * time.Second).Format(time.RFC1123), 0}, // not the HTTP format: ignored
		{now.Add(90 * time.Second).Format("Mon, 02 Jan 2006 15:04:05 GMT"), 90 * time.Second},
		{now.Add(-time.Hour).Format("Mon, 02 Jan 2006 15:04:05 GMT"), 0},
		{now.Add(24 * time.Hour).Format("Mon, 02 Jan 2006 15:04:05 GMT"), retryAfterMax},
	}
	for _, tt := range tests {
		if got := parseRetryAfter(tt.in, now); got != tt.want {
			t.Errorf("parseRetryAfter(%q) = %v, want %v", tt.in, got, tt.want)
		}
	}
}

func TestBackoff(t *testing.T) {
	for fails, base := range map[int]time.Duration{
		1: 500 * time.Millisecond, 2: time.Second, 3: 2 * time.Second, 7: 30 * time.Second, 40: 30 * time.Second,
	} {
		for range 200 {
			d := backoff(fails)
			if d < base/2 || d > base {
				t.Fatalf("backoff(%d) = %v, want in [%v, %v]", fails, d, base/2, base)
			}
		}
	}
}

// Command outputgen writes a reproducible pattern of bytes to stdout and/or
// stderr and checks a file against the same pattern. e2e-p4.sh pushes it into
// a sandbox, runs it as the command whose output the history must read back,
// and uses the same binary on the host to compute the expected size and
// SHA-256 of what the command writes and to find the first byte of a read-back
// that differs.
//
// The byte at an offset depends only on the stream, the pattern, the offset
// and, for the last byte, the -end mode, so a byte that is shifted, repeated or
// missing is found at its offset. The SHA-256 goes to the file named by
// -sha-out, never to the output.
//
//	outputgen -n 5242880 -out both -write 1,7,4096 -rate 1048576 -exit 3
//	outputgen -n 5242880 -out stdout -dry -sha-out expected.sha
//	outputgen -n 5242880 -out stdout -check readback.bin [-prefix]
package main

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Pattern kinds. Text is for answers that are read as UTF-8.
const (
	patternMix  = "mix"  // pseudo-random bytes, no period
	patternSeq  = "seq"  // offset modulo 256: every byte value in order
	patternText = "text" // printable ASCII from 0x20 to 0x7e, one byte per mix byte
)

// End modes say how the last byte of a stream is chosen.
const (
	endAny     = "any"     // whatever the pattern gives
	endNewline = "newline" // the last byte is '\n'
	endNone    = "none"    // the last byte is anything but '\n'
)

// config is what both the writer and the checker need to know about a stream.
type config struct {
	n       uint64
	pattern string
	end     string
}

func splitmix(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

// streamSalt keeps stdout and stderr different from each other.
func streamSalt(stream string) uint64 {
	if stream == "stderr" {
		return 2
	}
	return 1
}

// byteAt is the pattern: the byte of stream at offset i.
func byteAt(c config, stream string, i uint64) byte {
	var b byte
	switch c.pattern {
	case patternSeq:
		b = byte(i)
		if stream == "stderr" {
			b += 128
		}
	default:
		w := splitmix(i/8 ^ splitmix(streamSalt(stream)))
		b = byte(w >> (8 * (i % 8)))
		if c.pattern == patternText {
			b = 0x20 + b%95
		}
	}
	if i+1 == c.n {
		switch c.end {
		case endNewline:
			b = '\n'
		case endNone:
			if b == '\n' {
				b = '\r'
			}
		}
	}
	return b
}

// fill writes the bytes [off, off+len(buf)) of the stream into buf.
func fill(buf []byte, c config, stream string, off uint64) {
	for k := range buf {
		buf[k] = byteAt(c, stream, off+uint64(k))
	}
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

// run is main without the process: it returns the exit status.
func run(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("outputgen", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var (
		n       = fs.Uint64("n", 0, "bytes per selected stream")
		out     = fs.String("out", "stdout", "stdout, stderr or both")
		pattern = fs.String("pattern", patternMix, "mix, seq or text")
		end     = fs.String("end", endAny, "any, newline or none: how the last byte is chosen")
		sizes   = fs.String("write", "4096", "comma-separated write sizes, used in turn")
		rate    = fs.Uint64("rate", 0, "bytes per second over all streams; 0 is as fast as possible")
		code    = fs.Int("exit", 0, "exit status after the last write")
		shaOut  = fs.String("sha-out", "", "file that receives one \"STREAM SHA256 BYTES\" line per stream")
		dry     = fs.Bool("dry", false, "write nothing to stdout or stderr (with -sha-out: only compute the sums)")
		check   = fs.String("check", "", "compare this file with the pattern of the stream chosen by -out")
		prefix  = fs.Bool("prefix", false, "with -check: a file that is a correct prefix is fine")
	)
	if err := fs.Parse(args); err != nil {
		fmt.Fprintf(stderr, "outputgen: %v\n", err)
		return 2
	}
	c := config{n: *n, pattern: *pattern, end: *end}
	if c.pattern != patternMix && c.pattern != patternSeq && c.pattern != patternText {
		fmt.Fprintf(stderr, "outputgen: unknown -pattern %q\n", c.pattern)
		return 2
	}
	if c.end != endAny && c.end != endNewline && c.end != endNone {
		fmt.Fprintf(stderr, "outputgen: unknown -end %q\n", c.end)
		return 2
	}
	var names []string
	switch *out {
	case "stdout", "stderr":
		names = []string{*out}
	case "both":
		names = []string{"stdout", "stderr"}
	default:
		fmt.Fprintf(stderr, "outputgen: unknown -out %q\n", *out)
		return 2
	}
	if *check != "" {
		if len(names) != 1 {
			fmt.Fprintln(stderr, "outputgen: -check needs -out stdout or stderr")
			return 2
		}
		return runCheck(stdout, stderr, *check, c, names[0], *prefix)
	}
	var writeSizes []int
	for f := range strings.SplitSeq(*sizes, ",") {
		v, err := strconv.Atoi(strings.TrimSpace(f))
		if err != nil || v < 1 || v > 64<<20 {
			fmt.Fprintf(stderr, "outputgen: bad -write size %q\n", f)
			return 2
		}
		writeSizes = append(writeSizes, v)
	}
	if err := generate(stdout, stderr, c, names, writeSizes, *rate, *shaOut, *dry); err != nil {
		// stderr is one of the streams: a write error is the only thing
		// reported there, and only when the pattern was not being written.
		if *dry || !errors.Is(err, io.ErrClosedPipe) {
			fmt.Fprintf(stderr, "outputgen: %v\n", err)
		}
		return 2
	}
	return *code
}

// generate writes every selected stream, one write per stream in turn.
func generate(stdout, stderr io.Writer, c config, names []string, sizes []int, rate uint64, shaOut string, dry bool) error {
	type stream struct {
		name string
		w    io.Writer
		off  uint64
		next int
		sum  interface {
			io.Writer
			Sum([]byte) []byte
		}
	}
	var streams []*stream
	for _, name := range names {
		s := &stream{name: name, sum: sha256.New()}
		switch {
		case dry:
			s.w = io.Discard
		case name == "stdout":
			s.w = stdout
		default:
			s.w = stderr
		}
		streams = append(streams, s)
	}
	biggest := slices.Max(sizes)
	buf := make([]byte, biggest)
	start := time.Now()
	var sent uint64
	for {
		progressed := false
		for _, s := range streams {
			if s.off >= c.n {
				continue
			}
			size := uint64(sizes[s.next%len(sizes)])
			s.next++
			size = min(size, c.n-s.off)
			b := buf[:size]
			fill(b, c, s.name, s.off)
			if _, err := s.w.Write(b); err != nil {
				return fmt.Errorf("write %s at %d: %w", s.name, s.off, err)
			}
			s.sum.Write(b)
			s.off += size
			sent += size
			progressed = true
			if rate > 0 && !dry {
				due := start.Add(time.Duration(float64(sent) / float64(rate) * float64(time.Second)))
				time.Sleep(time.Until(due))
			}
		}
		if !progressed {
			break
		}
	}
	if shaOut == "" {
		return nil
	}
	var lines bytes.Buffer
	for _, s := range streams {
		fmt.Fprintf(&lines, "%s %s %d\n", s.name, hex.EncodeToString(s.sum.Sum(nil)), s.off)
	}
	return os.WriteFile(shaOut, lines.Bytes(), 0o600)
}

// runCheck compares a file with the pattern and says where it first differs.
// It prints one line on stdout: "identical N bytes", "prefix N of M bytes" or
// the first difference, and exits 0 for the first two and 1 otherwise.
func runCheck(stdout, stderr io.Writer, path string, c config, stream string, prefix bool) int {
	f, err := os.Open(path)
	if err != nil {
		fmt.Fprintf(stderr, "outputgen: %v\n", err)
		return 2
	}
	defer f.Close()
	r := bufio.NewReaderSize(f, 1<<20)
	want := make([]byte, 1<<20)
	got := make([]byte, 1<<20)
	var off uint64
	for {
		k, rerr := io.ReadFull(r, got)
		if rerr != nil && rerr != io.EOF && rerr != io.ErrUnexpectedEOF {
			fmt.Fprintf(stderr, "outputgen: read %s: %v\n", path, rerr)
			return 2
		}
		span := min(uint64(k), c.n-min(off, c.n))
		fill(want[:span], c, stream, off)
		if i := firstDiff(got[:span], want[:span]); i >= 0 {
			fmt.Fprintf(stdout, "differs at offset %d: got 0x%02x want 0x%02x\n", off+uint64(i), got[i], want[i])
			return 1
		}
		if uint64(k) > span {
			fmt.Fprintf(stdout, "longer: the file has bytes past the %d the pattern has, first extra at offset %d\n", c.n, c.n)
			return 1
		}
		off += uint64(k)
		if rerr != nil {
			break
		}
	}
	switch {
	case off == c.n:
		fmt.Fprintf(stdout, "identical %d bytes\n", off)
		return 0
	case prefix:
		fmt.Fprintf(stdout, "prefix %d of %d bytes\n", off, c.n)
		return 0
	default:
		fmt.Fprintf(stdout, "short: the file has %d bytes, the pattern %d\n", off, c.n)
		return 1
	}
}

// firstDiff is the index of the first byte where a and b (of equal length)
// differ, or -1.
func firstDiff(a, b []byte) int {
	for i := range a {
		if a[i] != b[i] {
			return i
		}
	}
	return -1
}

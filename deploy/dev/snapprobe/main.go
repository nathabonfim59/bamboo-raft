// Command snapprobe reads the object store of an end-to-end run
// (deploy/dev/e2e-p4-start.sh, e2e-p4-data.sh): snapshot manifests, their
// chunks and other objects, for the proofs of the deletion stages and the
// secret search of decoded chunks.
//
//	snapprobe [-s3.* flags] count PREFIX...
//	snapprobe [-s3.* flags] manifests PREFIX...
//	snapprobe [-s3.* flags] chunks MANIFEST_KEY...
//	snapprobe [-s3.* flags] unshared -doomed PREFIX[,PREFIX...] [-keep-only PREFIX[,PREFIX...]]
//	snapprobe [-s3.* flags] present KEY_FILE
//	snapprobe [-s3.* flags] search -patterns FILE MANIFEST_KEY...
//
// count prints "PREFIX N" per prefix: the objects under it. manifests prints
// the manifest keys under the prefixes, chunks the chunk keys the manifests
// name (each once, sorted). unshared prints the chunk keys that the manifests
// under the doomed prefixes name and no other manifest of the bucket does
// (with -keep-only: none of the manifests under those prefixes). present reads
// keys, one per line, and prints "present N absent M". search decodes every
// chunk of the manifests, in disk order, and prints for each label of the
// patterns file (lines LABEL<TAB>TEXT, as deploy/dev/e2e-p4-tool.py find
// reads them) "found LABEL N" with the number of chunks that hold one of its
// texts, then "searched chunks N bytes M".
//
// The object store's settings are the -s3.* flags with the BBRAFT_S3_*
// fallbacks every binary has; the secret key comes from a file or the
// environment only. Nothing a pattern holds is printed: labels and counts.
package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"slices"
	"strings"
	"syscall"

	"github.com/nathabonfim59/bamboo-raft/internal/objstore"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore/s3"
	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

const (
	// maxObject bounds one object read whole (a manifest or a chunk frame).
	maxObject = 64 << 20
	// minPattern is the shortest text a search accepts: a shorter one would
	// match by chance.
	minPattern = 8
)

func main() {
	fs := flag.NewFlagSet("snapprobe", flag.ContinueOnError)
	flags := s3.RegisterFlags(fs)
	if err := fs.Parse(os.Args[1:]); err != nil {
		os.Exit(2)
	}
	cfg, configured, err := flags.Config(os.LookupEnv)
	if err != nil || !configured {
		fmt.Fprintln(os.Stderr, "snapprobe: the object store is not configured:", cmpErr(err))
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	store, err := s3.New(ctx, cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, "snapprobe:", err)
		os.Exit(2)
	}
	if err := run(ctx, store, fs.Args(), os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "snapprobe:", err)
		os.Exit(1)
	}
}

func cmpErr(err error) string {
	if err == nil {
		return "no -s3.bucket"
	}
	return err.Error()
}

// run carries out one command against store.
func run(ctx context.Context, store objstore.Store, args []string, out io.Writer) error {
	if len(args) == 0 {
		return errors.New("a command is required: count, manifests, chunks, unshared, present or search")
	}
	cmd, rest := args[0], args[1:]
	switch cmd {
	case "count":
		for _, p := range rest {
			n := 0
			for _, err := range store.List(ctx, p) {
				if err != nil {
					return fmt.Errorf("list %s: %w", p, err)
				}
				n++
			}
			fmt.Fprintln(out, p, n)
		}
		return nil
	case "manifests":
		keys, err := manifestKeys(ctx, store, rest)
		if err != nil {
			return err
		}
		return printLines(out, keys)
	case "chunks":
		set, err := chunksOf(ctx, store, rest)
		if err != nil {
			return err
		}
		return printLines(out, sortedKeys(set))
	case "unshared":
		f := flag.NewFlagSet("unshared", flag.ContinueOnError)
		doomed := f.String("doomed", "", "comma separated manifest prefixes whose chunks are looked at")
		keepOnly := f.String("keep-only", "", "comma separated prefixes of the manifests that keep chunks (default: every other manifest)")
		if err := f.Parse(rest); err != nil {
			return err
		}
		keys, err := unshared(ctx, store, splitList(*doomed), splitList(*keepOnly))
		if err != nil {
			return err
		}
		return printLines(out, keys)
	case "present":
		if len(rest) != 1 {
			return errors.New("present takes one key file")
		}
		return present(ctx, store, rest[0], out)
	case "search":
		f := flag.NewFlagSet("search", flag.ContinueOnError)
		patterns := f.String("patterns", "", "file of LABEL<TAB>TEXT lines")
		if err := f.Parse(rest); err != nil {
			return err
		}
		pats, err := readPatterns(*patterns)
		if err != nil {
			return err
		}
		return search(ctx, store, pats, f.Args(), out)
	}
	return fmt.Errorf("unknown command %q", cmd)
}

func splitList(s string) []string {
	var out []string
	for p := range strings.SplitSeq(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func printLines(out io.Writer, lines []string) error {
	for _, l := range lines {
		if _, err := fmt.Fprintln(out, l); err != nil {
			return err
		}
	}
	return nil
}

// manifestKeys lists the manifest keys under each prefix; a prefix must be
// one of manifests/.
func manifestKeys(ctx context.Context, store objstore.Store, prefixes []string) ([]string, error) {
	var keys []string
	for _, p := range prefixes {
		if !strings.HasPrefix(p, snapformat.ManifestPrefix) {
			return nil, fmt.Errorf("%q is not under %s", p, snapformat.ManifestPrefix)
		}
		for info, err := range store.List(ctx, p) {
			if err != nil {
				return nil, fmt.Errorf("list %s: %w", p, err)
			}
			if _, _, err := snapformat.ParseManifestKey(info.Key); err == nil {
				keys = append(keys, info.Key)
			}
		}
	}
	return keys, nil
}

func readObject(ctx context.Context, store objstore.Store, key string) ([]byte, error) {
	r, err := store.Get(ctx, key, 0, -1)
	if err != nil {
		return nil, fmt.Errorf("get %s: %w", key, err)
	}
	defer r.Close()
	b, err := io.ReadAll(io.LimitReader(r, maxObject+1))
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", key, err)
	}
	if len(b) > maxObject {
		return nil, fmt.Errorf("%s is larger than %d bytes", key, maxObject)
	}
	return b, nil
}

func readManifest(ctx context.Context, store objstore.Store, key string) (*snapformat.Manifest, error) {
	b, err := readObject(ctx, store, key)
	if err != nil {
		return nil, err
	}
	m, err := snapformat.DecodeManifest(b)
	if err != nil {
		return nil, fmt.Errorf("decode %s: %w", key, err)
	}
	return m, nil
}

// chunksOf is the set of chunk keys the manifests name.
func chunksOf(ctx context.Context, store objstore.Store, manifests []string) (map[string]struct{}, error) {
	set := map[string]struct{}{}
	for _, key := range manifests {
		m, err := readManifest(ctx, store, key)
		if err != nil {
			return nil, err
		}
		for k := range m.ChunkKeys() {
			set[k] = struct{}{}
		}
	}
	return set, nil
}

func sortedKeys(set map[string]struct{}) []string {
	keys := make([]string, 0, len(set))
	for k := range set {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

// unshared is the chunks of the doomed manifests that no keeping manifest
// names. The keeping manifests are those under keepOnly, or every manifest
// of the bucket outside the doomed prefixes.
func unshared(ctx context.Context, store objstore.Store, doomed, keepOnly []string) ([]string, error) {
	if len(doomed) == 0 {
		return nil, errors.New("-doomed names no prefix")
	}
	doomedKeys, err := manifestKeys(ctx, store, doomed)
	if err != nil {
		return nil, err
	}
	if len(doomedKeys) == 0 {
		return nil, errors.New("no manifest under the doomed prefixes: nothing to compute from")
	}
	keepPrefixes := keepOnly
	if len(keepPrefixes) == 0 {
		keepPrefixes = []string{snapformat.ManifestPrefix}
	}
	all, err := manifestKeys(ctx, store, keepPrefixes)
	if err != nil {
		return nil, err
	}
	keep := slices.DeleteFunc(all, func(k string) bool { return slices.Contains(doomedKeys, k) })
	set, err := chunksOf(ctx, store, doomedKeys)
	if err != nil {
		return nil, err
	}
	kept, err := chunksOf(ctx, store, keep)
	if err != nil {
		return nil, err
	}
	for k := range kept {
		delete(set, k)
	}
	return sortedKeys(set), nil
}

// present counts the keys of the file that exist.
func present(ctx context.Context, store objstore.Store, file string, out io.Writer) error {
	f, err := os.Open(file)
	if err != nil {
		return err
	}
	defer f.Close()
	var have, absent int
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		key := strings.TrimSpace(sc.Text())
		if key == "" {
			continue
		}
		_, err := store.Head(ctx, key)
		switch {
		case err == nil:
			have++
		case errors.Is(err, objstore.ErrNotFound):
			absent++
		default:
			return fmt.Errorf("head %s: %w", key, err)
		}
	}
	if err := sc.Err(); err != nil {
		return err
	}
	_, err = fmt.Fprintln(out, "present", have, "absent", absent)
	return err
}

// pattern is one text to look for, under its label.
type pattern struct {
	label string
	text  []byte
}

func readPatterns(path string) ([]pattern, error) {
	if path == "" {
		return nil, errors.New("-patterns is required")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var pats []pattern
	for line := range bytes.SplitSeq(raw, []byte("\n")) {
		if len(line) == 0 {
			continue
		}
		label, text, ok := bytes.Cut(line, []byte("\t"))
		if !ok || len(label) == 0 || len(text) < minPattern {
			return nil, errors.New("a pattern has no label or is too short to search for")
		}
		pats = append(pats, pattern{label: string(label), text: text})
	}
	if len(pats) == 0 {
		return nil, errors.New("no patterns: the search would prove nothing")
	}
	return pats, nil
}

// search decodes the chunks of each manifest in disk order and counts, per
// label, the chunks that hold one of its texts. Consecutive chunks are
// searched across their border.
func search(ctx context.Context, store objstore.Store, pats []pattern, manifests []string, out io.Writer) error {
	if len(manifests) == 0 {
		return errors.New("search names no manifest")
	}
	keep := 0
	for _, p := range pats {
		keep = max(keep, len(p.text)-1)
	}
	found := map[string]int{}
	var chunks, total int
	buf := make([]byte, 0, snapformat.ChunkSize)
	for _, key := range manifests {
		m, err := readManifest(ctx, store, key)
		if err != nil {
			return err
		}
		var tail []byte
		next := uint64(0)
		for _, e := range m.Chunks {
			if e.Index != next || e.Zero {
				tail = nil
			}
			next = e.Index + 1
			if e.Zero {
				continue
			}
			obj, err := readObject(ctx, store, snapformat.ChunkKey(e.Hash))
			if err != nil {
				return err
			}
			data, err := snapformat.DecodeChunk(e.Hash, obj, buf[:0])
			if err != nil {
				return fmt.Errorf("decode a chunk of %s: %w", key, err)
			}
			chunks++
			total += len(data)
			window := append(slices.Clone(tail), data...)
			seen := map[string]bool{}
			for _, p := range pats {
				if !seen[p.label] && bytes.Contains(window, p.text) {
					seen[p.label] = true
					found[p.label]++
				}
			}
			tail = slices.Clone(window[max(0, len(window)-keep):])
		}
	}
	var labels []string
	for _, p := range pats {
		if !slices.Contains(labels, p.label) {
			labels = append(labels, p.label)
		}
	}
	for _, l := range labels {
		fmt.Fprintln(out, "found", l, found[l])
	}
	_, err := fmt.Fprintln(out, "searched chunks", chunks, "bytes", total)
	return err
}

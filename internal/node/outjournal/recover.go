package outjournal

import (
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"slices"
	"strconv"
	"strings"

	"google.golang.org/protobuf/proto"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// Names in a sandbox's directory that are no journals. No command id has a
// dot.
const (
	droppedPrefix = ".drop-" // deleted by the syncer, or the next Open
	damagedPrefix = ".bad-"  // kept for a look, until the sandbox is erased
)

// maxMeta bounds meta.json.
const maxMeta = 4 << 10

// moveAside renames a journal's directory to a name that is no journal.
func (s *Store) moveAside(dir, sandbox, prefix, command string) (string, error) {
	for range 100 {
		s.mu.Lock()
		s.drops++
		n := s.drops
		s.mu.Unlock()
		path := fmt.Sprintf("%s/%s%s.%d", sandbox, prefix, command, n)
		err := s.fs.rename(dir, path)
		if err == nil || !errors.Is(err, fs.ErrExist) {
			return path, err
		}
	}
	return "", fmt.Errorf("move %s aside: %w", dir, fs.ErrExist)
}

// recover reads what is in the directory. One journal's trouble never fails
// it.
func (s *Store) recover() error {
	entries, err := s.fs.readDir(".")
	if err != nil {
		return fmt.Errorf("outjournal: open: %w", err)
	}
	for _, e := range entries {
		if !e.IsDir() || !ids.ValidSandbox(e.Name()) {
			s.log.Warn("output journal: unknown entry", "path", e.Name())
			continue
		}
		s.recoverSandbox(e.Name())
	}
	return nil
}

func (s *Store) recoverSandbox(id string) {
	entries, err := s.fs.readDir(id)
	if err != nil {
		s.log.Error("output journal: can't read a sandbox's journals", "path", id, "error", err)
		s.mu.Lock()
		s.markUnreadLocked(s.sandboxLocked(id), "")
		s.mu.Unlock()
		return
	}
	s.mu.Lock()
	sb := s.sandboxLocked(id) // the syncer does not run yet
	s.mu.Unlock()
	for _, e := range entries {
		path := id + "/" + e.Name()
		switch {
		case e.IsDir() && validCommand(e.Name()):
			j, err := s.recoverJournal(id, e.Name())
			if err == nil && j != nil {
				s.adopt(sb, j)
				continue
			}
			if err == nil {
				// A journal that never was holds no output: if its directory
				// can't be removed it only takes space, and stays NOT_FOUND.
				if err = s.fs.removeAll(path); err == nil {
					continue
				}
				s.log.Error("output journal: can't remove a journal that never was", "path", path, "error", err)
				break
			}
			if !errors.Is(err, errBad) {
				// The disk or the process had a bad moment, which says
				// nothing about the journal. Its directory keeps its id
				// taken, and Read says that it may still be there.
				s.mu.Lock()
				s.markUnreadLocked(sb, e.Name())
				s.mu.Unlock()
				s.log.Error("output journal: can't be read now, left for the next start", "journal", path, "error", err)
				break
			}
			aside, rerr := s.moveAside(path, id, damagedPrefix, e.Name())
			if rerr != nil {
				aside = path
			}
			s.log.Error("output journal: unreadable, moved aside", "journal", path, "to", aside, "error", errors.Join(err, rerr))
			path = aside
		case strings.HasPrefix(e.Name(), droppedPrefix):
			if err = s.fs.removeAll(path); err == nil {
				continue
			}
			s.log.Error("output journal: can't delete a dropped journal", "path", path, "error", err)
		case !strings.HasPrefix(e.Name(), damagedPrefix):
			s.log.Warn("output journal: unknown entry", "path", path)
		}
		// Whatever stays is the sandbox's and takes space.
		_, blocks, err := s.walk(path)
		if err != nil {
			s.log.Error("output journal: can't measure", "path", path, "error", err)
		}
		s.chargeLocked(sb, blocks*block)
	}
	if len(sb.journals) == 0 && sb.used == 0 {
		if err := s.fs.remove(id); err != nil && !errors.Is(err, fs.ErrExist) {
			s.log.Warn("output journal: can't remove an empty directory", "path", id, "error", err)
		}
	}
	s.mu.Lock()
	s.forgetLocked(sb)
	s.mu.Unlock()
}

// adopt puts a recovered journal into the store and, after a host crash,
// ends its command.
func (s *Store) adopt(sb *sandbox, j *Journal) {
	j.mu.Lock()
	defer j.mu.Unlock()
	s.mu.Lock()
	s.addLocked(sb, j)
	blocks := j.blocks
	j.blocks = 0
	j.countLocked(blocks)
	s.mu.Unlock()
	// A suspended journal of another boot stays open: its snapshot holds the
	// process, and the node decides (settleJournals) once it knows whether the
	// snapshot is still there.
	if j.other && j.running && j.ended == nil && !j.suspended {
		j.finishLocked(End{Status: nodev1.CommandStatus_COMMAND_STATUS_LOST, Truncated: true})
	}
	if k := len(j.segs); !j.metaSynced || k > 0 && !j.syncedLocked(j.segs[k-1]) || j.releasableLocked() {
		j.touchLocked(true)
	}
}

// segFile is a segment found on the disk.
type segFile struct {
	num  uint32
	size int64
	head head
	rec  record
	ok   bool // the head is valid
}

// recoverJournal reads one journal. It returns nil without an error for a
// directory that is none: its creation or deletion was interrupted, or a host
// crash came before anything of it was synced. An error is errBad when what a
// sync once put there is damaged beyond use; any other is of the moment.
func (s *Store) recoverJournal(sandbox, command string) (*Journal, error) {
	dir, seed := sandbox+"/"+command, seedOf(sandbox, command)
	st, stOK, err := readState(s.fs, dir, seed)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("state: %w", err)
	}
	wasSynced := stOK && st.syncSeg != 0
	m, err := s.readMeta(dir)
	if err == nil && (m.Sandbox != sandbox || m.Command != command) {
		err = fmt.Errorf("%w: meta.json is of another journal", errBad)
	}
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil, nil // the first thing made and the first that goes
	case errors.Is(err, errBad) && !wasSynced:
		return nil, nil
	case err != nil:
		return nil, fmt.Errorf("meta.json: %w", err)
	}
	j := newJournal(s, Spec{Sandbox: sandbox, Command: command, ProcessID: m.ProcessID, MaxStreamBytes: m.MaxStreamBytes})
	hex.Decode(j.spec.TextSum[:], []byte(m.TextSHA256)) // readMeta checked it
	j.created, j.bootID, j.other = m.CreatedAtUnixMs, m.BootID, m.BootID != s.opts.BootID
	j.gen, j.metaSynced, j.truncated = st.gen, wasSynced, stOK && st.truncated
	if j.suspended, err = s.suspendMark(dir); err != nil {
		return nil, fmt.Errorf("suspended mark: %w", err)
	}

	files, err := j.findSegments()
	if err != nil {
		return nil, err
	}
	if len(files) > 0 {
		j.next = files[len(files)-1].num + 1
	}
	chain := chainOf(files, st)
	if len(chain) == 0 && wasSynced {
		return nil, fmt.Errorf("%w: no readable segment", errBad)
	}
	if err := j.readChain(chain, st, stOK); err != nil {
		return nil, err
	}
	// The rest is void: never finished, given up, or after a hole.
	for _, f := range files {
		if slices.ContainsFunc(j.segs, func(seg *segment) bool { return seg.num == f.num }) {
			continue
		}
		seg := &segment{num: f.num, blocks: blocksOf(f.size)}
		if err := s.fs.remove(j.segPath(f.num)); err != nil {
			s.log.Error("output journal: can't delete a void segment", "path", j.segPath(f.num), "error", err)
			j.garbage = append(j.garbage, seg)
			j.blocks += seg.blocks
		}
	}
	return j, nil
}

func (s *Store) readMeta(dir string) (meta, error) {
	f, err := s.fs.open(dir + "/" + metaName)
	if err != nil {
		return meta{}, err
	}
	defer f.Close() // read-only
	b := make([]byte, maxMeta+1)
	n, err := f.ReadAt(b, 0)
	if err != nil && !errors.Is(err, io.EOF) {
		return meta{}, err
	}
	var m meta
	if n > maxMeta {
		return meta{}, fmt.Errorf("%w: too long", errBad)
	}
	if err := json.Unmarshal(b[:n], &m); err != nil {
		return meta{}, fmt.Errorf("%w: %w", errBad, err)
	}
	if sum, err := hex.DecodeString(m.TextSHA256); err != nil || len(sum) != 32 || m.Version != 1 ||
		m.BootID == "" || !validTime(m.CreatedAtUnixMs) {
		return meta{}, fmt.Errorf("%w: bad content", errBad)
	}
	return m, nil
}

// findSegments lists the journal's segment files in order, with their heads.
func (j *Journal) findSegments() ([]segFile, error) {
	entries, err := j.s.fs.readDir(j.dir)
	if err != nil {
		return nil, err
	}
	var files []segFile
	for _, e := range entries {
		name, ok := strings.CutSuffix(e.Name(), ".seg")
		num, err := strconv.ParseUint(name, 10, 32)
		if !ok || len(name) != 8 || err != nil || num == 0 {
			continue
		}
		f := segFile{num: uint32(num)}
		path := j.segPath(f.num)
		if f.size, err = j.s.fs.size(path); err != nil {
			return nil, err
		}
		err = j.eachRecord(f.num, 0, min(f.size, headLen), func(_ int64, r record) error {
			if r.kind != kindHead || !validTime(r.at) {
				return errBad
			}
			if f.head, err = decodeHead(r.payload); err != nil {
				return err
			}
			r.payload = nil
			f.rec, f.ok = r, f.head.prev < f.num && validTime(f.head.started)
			return nil
		})
		if err != nil && !errors.Is(err, errBad) {
			return nil, err
		}
		files = append(files, f)
	}
	slices.SortFunc(files, func(a, b segFile) int { return int(int64(a.num) - int64(b.num)) })
	return files, nil
}

// eachRecord calls fn with the records of a segment file from pos to end,
// until one is bad or fn fails.
func (j *Journal) eachRecord(num uint32, pos, end int64, fn func(pos int64, r record) error) error {
	f, err := j.s.fs.open(j.segPath(num))
	if err != nil {
		return err
	}
	defer f.Close() // read-only
	bp := j.s.bufs.Get().(*[]byte)
	defer j.s.bufs.Put(bp)
	sc := scanner{r: f, seed: j.seed, num: num, pos: pos, end: end, buf: *bp}
	for {
		at := sc.pos
		r, err := sc.next()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err == nil {
			err = fn(at, r)
		}
		if err != nil {
			return err
		}
	}
}

// chainOf picks the segments that make up the journal, oldest first. Each
// names the one before it, so the newest one with an unbroken line to the
// beginning tells. The line may begin where older segments were acknowledged
// and deleted; it is broken where a segment is there but has no valid head,
// as a host crash leaves them.
func chainOf(files []segFile, st state) []segFile {
	byNum := map[uint32]segFile{}
	for _, f := range files {
		byNum[f.num] = f
	}
	for _, top := range slices.Backward(files) {
		if !top.ok {
			continue
		}
		chain := []segFile{top}
		for first := top; ; {
			if first.head.prev == 0 {
				return chain
			}
			prev, there := byNum[first.head.prev]
			if there && !prev.ok {
				break
			}
			if !there {
				older := slices.ContainsFunc(files, func(f segFile) bool { return f.ok && f.num < first.num })
				if older && (st.acked[0] < first.head.start[0] || st.acked[1] < first.head.start[1]) {
					break
				}
				return chain
			}
			chain = slices.Insert(chain, 0, prev)
			first = prev
		}
	}
	return nil
}

// readChain checks every record of the chain and rebuilds the journal from
// them. Where that stops early:
//
//   - at the end of the last segment, a write was cut off: the rest is void;
//   - after a host crash above the synced position, the disk does not have
//     what was written: that is the end of what is known;
//   - elsewhere the disk lost something it had: a gap up to the next segment
//     or the last position that was synced.
func (j *Journal) readChain(chain []segFile, st state, stOK bool) error {
	synced := map[uint32]int64{} // how much of a segment was synced and is good
	var floor [2]int64           // the ends the server may know
	if stOK {
		floor = [2]int64{max(st.acked[0], st.syncOff[0]), max(st.acked[1], st.syncOff[1])}
	}
	for i, f := range chain {
		if i > 0 && (f.head.start[0] < j.rec[0] || f.head.start[1] < j.rec[1]) {
			return fmt.Errorf("%w: segment %d begins before its predecessor ends", errBad, f.num)
		}
		last := i == len(chain)-1
		limit := f.size
		if !last {
			limit = chain[i+1].head.prevLen
		}
		seg, err := j.readSegment(f, limit)
		if err != nil && !errors.Is(err, errBad) {
			return err
		}
		if stOK && (f.num < st.syncSeg || f.num == st.syncSeg) {
			synced[f.num] = seg.size
			if f.num == st.syncSeg {
				synced[f.num] = min(seg.size, st.syncPos)
			}
		}
		if err == nil {
			continue
		}
		beyond := !stOK || f.num > st.syncSeg || f.num == st.syncSeg && seg.size >= st.syncPos
		if beyond && (j.other || last) {
			break
		}
		j.truncated = true
		j.s.log.Error("output journal: damaged output becomes a gap", "journal", j.dir, "segment", f.num, "at", seg.size, "error", err)
	}

	if n := len(j.segs); n > 0 {
		first := j.segs[0]
		j.acked = first.start
		if stOK {
			for i := range j.acked {
				j.acked[i] = max(j.acked[i], st.acked[i])
			}
		}
	}
	j.end = j.rec
	for i := range j.end {
		if !j.running {
			break
		}
		if j.ended == nil && floor[i] > j.end[i] {
			j.end[i], j.truncated = floor[i], true
		}
		j.acked[i] = min(j.acked[i], j.end[i])
	}
	if j.ended != nil && j.truncated && !j.ended.Truncated {
		j.ended.Truncated = true
	}

	// Nothing above the recorded position counts as synced, whoever wrote
	// it: in the same boot it may only be in the page cache.
	for _, seg := range j.segs {
		pos, ok := synced[seg.num]
		if !ok {
			break
		}
		seg.linked = true
		j.syncSeg, j.syncPos, j.syncOff = seg.num, pos, seg.end
		j.syncEnd = seg.finished && pos == seg.size
		if pos < seg.size {
			// The offsets there were checked when the state was written.
			j.syncOff = [2]int64{min(st.syncOff[0], seg.end[0]), min(st.syncOff[1], seg.end[1])}
			break
		}
	}
	return nil
}

// readSegment adds f to the journal with all its records up to limit, or up
// to a bad one.
func (j *Journal) readSegment(f segFile, limit int64) (*segment, error) {
	h := f.head
	if h.start != j.rec && len(j.segs) > 0 {
		j.truncated = true
	}
	j.running, j.started = true, h.started
	j.truncated = j.truncated || h.flags&headTruncated != 0
	for i := range j.cut {
		j.cut[i] = j.cut[i] || h.flags&cutFlag(Stream(i)) != 0
	}
	j.seq = max(j.seq, f.rec.seq)
	seg := &segment{num: f.num, size: headLen, start: h.start, end: h.start, blocks: blocksOf(f.size)}
	j.segs = append(j.segs, seg)
	j.blocks += seg.blocks
	bad := func(what string) error { return fmt.Errorf("%w: %s", errBad, what) }
	if limit < headLen {
		return seg, bad("short segment")
	}
	err := j.eachRecord(f.num, headLen, min(limit, f.size), func(pos int64, r record) error {
		if seg.finished {
			return bad("record after the end")
		}
		if r.seq < j.seq || !validTime(r.at) {
			return bad("order")
		}
		before := mark{pos, seg.end}
		switch r.kind {
		case kindData, kindGap:
			if r.offset != seg.end[r.stream] {
				return bad("offset")
			}
			to := r.offset + int64(len(r.payload))
			if r.kind == kindGap {
				var err error
				if to, err = r.gapEnd(); err != nil {
					return err
				}
				j.truncated = true
			}
			seg.end[r.stream] = to
		case kindCut:
			j.cut[r.stream], j.truncated = true, true
		case kindFinished:
			fin := new(nodev1.OutputFinished)
			if err := proto.Unmarshal(r.payload, fin); err != nil {
				return bad("end")
			}
			if fin.StdoutBytes != seg.end[0] || fin.StderrBytes != seg.end[1] {
				return bad("end's offsets")
			}
			j.ended, seg.finished = fin, true
			j.truncated = j.truncated || fin.Truncated
		default:
			return bad("kind")
		}
		j.seq = r.seq
		seg.addMark(before)
		seg.size = pos + headerLen + int64(len(r.payload))
		return nil
	})
	if err == nil && seg.size < limit {
		err = bad("cut off")
	}
	j.rec = seg.end
	if len(seg.marks) > 0 {
		seg.marks = slices.Clip(seg.marks)
	}
	return seg, err
}

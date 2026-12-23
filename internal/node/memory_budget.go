package node

// The memory snapshot budget: Config.MemorySnapshotsMax bounds the bytes of the
// snapshot files the node holds, and the free disk bounds what a save can
// write. A suspend reserves the VM's whole RAM plus suspendSpaceMargin before it
// asks the guest to prepare, so two suspends that together do not fit cannot
// both start a save.
//
// One source of truth: the bytes held are the sizes in the VMs' records
// (memorySnapshotBytes), never a second counter; the only state added here is
// Manager.memReserved, the bytes promised to saves in flight, and it is
// guarded together with the check by Manager.memMu. Lock order: memMu, then
// Manager.mu, then a VM's mu; nothing takes memMu while holding either.

// memReservation is one suspend's claim on the budget and the disk. The
// zero value and a released reservation hold nothing.
type memReservation struct {
	m     *Manager
	bytes uint64
}

// reserveMemory claims need bytes for a snapshot, or reports why it cannot: the
// budget (held snapshot bytes plus reservations in flight above
// MemorySnapshotsMax), or the disk (free space, net of the disk promised to
// the VMs and of the reservations in flight). A disk that cannot be read
// refuses.
func (m *Manager) reserveMemory(ramBytes uint64) (*memReservation, bool) {
	need := ramBytes + suspendSpaceMargin
	// The disk is read before memMu is taken: no I/O inside the critical
	// section. A number a moment old only matters against reservations, which
	// are compared under the lock.
	free, err := m.diskFree()
	if err != nil {
		m.log.Warn("node: suspend: disk free", "error", err)
		return nil, false
	}
	promise, err := m.diskPromiseBytes(free)
	if err != nil {
		m.log.Warn("node: suspend: disk promise", "error", err)
		return nil, false
	}
	m.mu.Lock()
	reserved, ok := m.reserved.diskBytes()
	m.mu.Unlock()
	if !ok || reserved > promise {
		return nil, false
	}
	promise -= reserved
	m.memMu.Lock()
	defer m.memMu.Unlock()
	inFlight := m.memReserved
	held := m.memorySnapshotBytes()
	limit := m.cfg.MemorySnapshotsMax
	// A file being written lowers free and is also still reserved in full
	// until the save ends, and the record counts the same bytes between its
	// commit and the release: a concurrent suspend sees them twice, which can
	// only refuse early, never overrun.
	if held > limit || inFlight > limit-held || need > limit-held-inFlight ||
		inFlight > promise || need > promise-inFlight ||
		inFlight > free || need > free-inFlight {
		return nil, false
	}
	m.memReserved += need
	return &memReservation{m: m, bytes: need}, true
}

// shrink keeps size bytes of the reservation (the file's real size) and gives
// the rest back. It never grows a reservation.
func (r *memReservation) shrink(size uint64) {
	if r == nil || r.m == nil {
		return
	}
	r.m.memMu.Lock()
	defer r.m.memMu.Unlock()
	if size < r.bytes {
		r.m.memReserved -= r.bytes - size
		r.bytes = size
	}
}

// release gives back everything still held; calling it again does nothing. A
// suspend calls it once the record carries the file's size (or the file is
// gone), so the bytes are counted at least once at every moment.
func (r *memReservation) release() {
	if r == nil || r.m == nil {
		return
	}
	r.m.memMu.Lock()
	defer r.m.memMu.Unlock()
	r.m.memReserved -= r.bytes
	r.bytes = 0
}

// memoryReservedBytes is what saves in flight hold.
func (m *Manager) memoryReservedBytes() uint64 {
	m.memMu.Lock()
	defer m.memMu.Unlock()
	return m.memReserved
}

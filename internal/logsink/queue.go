package logsink

// blockItems is the number of items in one block of an itemQueue.
const blockItems = 512

// itemQueue is a FIFO of items kept in fixed-size blocks, so that dropping
// from the front and appending at the back never copy the queue and the memory
// held is the live items plus at most two blocks. Not safe for concurrent use:
// the Sink's mutex guards it.
type itemQueue struct {
	blocks [][]item // blocks[0][head:] is the front
	head   int
	n      int
}

func (q *itemQueue) len() int { return q.n }

// slots is the number of item slots held, for tests of memory use.
func (q *itemQueue) slots() int {
	n := 0
	for _, b := range q.blocks {
		n += cap(b)
	}
	return n
}

func (q *itemQueue) push(it item) {
	if len(q.blocks) == 0 || len(q.blocks[len(q.blocks)-1]) == blockItems {
		q.blocks = append(q.blocks, make([]item, 0, blockItems))
	}
	last := len(q.blocks) - 1
	q.blocks[last] = append(q.blocks[last], it)
	q.n++
}

// front returns the oldest item. The queue must not be empty.
func (q *itemQueue) front() *item { return &q.blocks[0][q.head] }

// at returns the i-th item from the front (0 is front).
func (q *itemQueue) at(i int) *item {
	i += q.head
	return &q.blocks[i/blockItems][i%blockItems]
}

// pop removes the oldest item. The queue must not be empty.
func (q *itemQueue) pop() {
	q.blocks[0][q.head] = item{}
	q.head++
	q.n--
	if q.head < len(q.blocks[0]) {
		return
	}
	q.head = 0
	if len(q.blocks) == 1 {
		// Keep one block so a queue that oscillates around empty does not
		// allocate each time.
		q.blocks[0] = q.blocks[0][:0]
		return
	}
	q.blocks[0] = nil
	q.blocks = q.blocks[1:]
}

// release drops the memory of an empty queue that held a burst.
func (q *itemQueue) release() {
	if q.n == 0 && len(q.blocks) > 1 {
		q.blocks, q.head = nil, 0
	}
}

// prepend puts items in front of the queue, in order.
func (q *itemQueue) prepend(items []item) {
	var nq itemQueue
	for _, it := range items {
		nq.push(it)
	}
	for q.n > 0 {
		nq.push(*q.front())
		q.pop()
	}
	*q = nq
}

package logsink

import "testing"

func TestItemQueue(t *testing.T) {
	var q itemQueue
	next, want := uint64(1), uint64(1)
	pushN := func(n int) {
		for range n {
			q.push(item{seq: next})
			next++
		}
	}
	popN := func(n int) {
		t.Helper()
		for range n {
			if got := q.front().seq; got != want {
				t.Fatalf("front = %d, want %d", got, want)
			}
			q.pop()
			want++
		}
	}
	pushN(3)
	popN(2)
	pushN(blockItems*3 + 7) // several blocks
	if q.len() != blockItems*3+8 {
		t.Fatalf("len = %d", q.len())
	}
	if got := q.at(5).seq; got != want+5 {
		t.Fatalf("at(5) = %d, want %d", got, want+5)
	}
	if got := q.at(q.len() - 1).seq; got != next-1 {
		t.Fatalf("at(last) = %d, want %d", got, next-1)
	}
	popN(blockItems + 1)
	q.prepend([]item{{seq: 100}, {seq: 101}})
	if q.front().seq != 100 || q.at(1).seq != 101 || q.at(2).seq != want {
		t.Fatal("prepend order")
	}
	q.pop()
	q.pop()
	popN(q.len())
	if q.len() != 0 {
		t.Fatal("not empty")
	}
	q.release()
	if q.slots() > blockItems {
		t.Fatalf("an empty queue holds %d slots", q.slots())
	}
	pushN(1) // usable again
	popN(1)
}

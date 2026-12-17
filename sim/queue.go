package sim

import (
	"cmp"
	"container/heap"
)

// Implements container/heap. Ordered by (At, Requeued, Seq).
type eventQueue []Event

func (q eventQueue) Len() int {
	return len(q)
}

// At first, then Requeued, then Seq. Never anything else.
func (q eventQueue) Less(i, j int) bool {
	return q[i].compare(q[j]) < 0
}

// compare orders events as the queue pops them.
func (e Event) compare(o Event) int {
	switch {
	case e.At != o.At:
		return cmp.Compare(e.At, o.At)
	case e.Requeued != o.Requeued:
		if e.Requeued {
			return -1
		}
		return 1
	}
	return cmp.Compare(e.Seq, o.Seq)
}

// fix restores the heap after events were removed in place.
func (q *eventQueue) fix() {
	heap.Init(q)
}

func (q eventQueue) Swap(i, j int) {
	q[i], q[j] = q[j], q[i]
}

func (q *eventQueue) Push(x any) {
	*q = append(*q, x.(Event))
}

func (q *eventQueue) Pop() any {
	old := *q
	n := len(old)
	e := old[n-1]
	old[n-1] = Event{} // release the Data and In references
	*q = old[:n-1]
	return e
}

func (q eventQueue) Peek() (Event, bool) {
	if len(q) == 0 {
		return Event{}, false
	}
	return q[0], true
}

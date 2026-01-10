package syncx

import (
	"runtime"
	"sync/atomic"
)

type ringSlot[T any] struct {
	seq   atomic.Uint64
	entry T
}

type MPSCRing[T any] struct {
	mask uint64
	slots []ringSlot[T]

	head atomic.Uint64 // producers
	tail atomic.Uint64 // consumer
}

func NewMPSCRing[T any](size uint64) *MPSCRing[T] {
	if size&(size-1) != 0 {
		panic("ring size must be power of 2")
	}

	r := &MPSCRing[T]{
		mask:  size - 1,
		slots: make([]ringSlot[T], size),
	}

	// Initialize sequence numbers
	for i := uint64(0); i < size; i++ {
		r.slots[i].seq.Store(i)
	}

	return r
}

func (r *MPSCRing[T]) TryEnqueue(e T) bool {
	for {
		head := r.head.Load()
		slot := &r.slots[head&r.mask]

		seq := slot.seq.Load()
		if seq != head {
			return false // full
		}

		if r.head.CompareAndSwap(head, head+1) {
			slot.entry = e
			// publish
			slot.seq.Store(head + 1)
			return true
		}
		runtime.Gosched()
	}
}

func (r *MPSCRing[T]) Dequeue() (T, bool) {
	tail := r.tail.Load()
	slot := &r.slots[tail&r.mask]

	if slot.seq.Load() != tail+1 {
		var v T
		return v, false
	}

	e := slot.entry
	// mark slot free
	slot.seq.Store(tail + r.mask + 1)
	r.tail.Store(tail + 1)
	return e, true
}

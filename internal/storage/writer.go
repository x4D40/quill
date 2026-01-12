package storage

import (
	"errors"
	"time"

	"github.com/x4D40/quill/internal/syncx"
	"github.com/x4D40/quill/pkg/proto"
)


type ringEntry struct {
	data   []byte
	future *syncx.Future[proto.RecordID]
}

type pendingWrite struct {
	fut   *syncx.Future[proto.RecordID]
	value proto.RecordID
}

type WriterConfig struct {
	Dir            string
	MaxSegmentSize int64

	FlushInterval time.Duration
	MaxBatchBytes int

	RingSize uint64
}

type Writer struct {
	ring *syncx.MPSCRing[ringEntry]

	segment *Segment
	segID   uint32
	cfg     WriterConfig

	memBuf  []byte
	pending []pendingWrite

	stop chan struct{}
}

func NewWriter(cfg WriterConfig) (*Writer, error) {
	seg, err := OpenSegment(cfg.Dir, 0)
	if err != nil {
		return nil, err
	}

	w := &Writer{
		ring:    syncx.NewMPSCRing[ringEntry](cfg.RingSize),
		segment: seg,
		cfg:     cfg,
		stop:    make(chan struct{}),
	}

	go w.loop()
	return w, nil
}

func (w *Writer) Write(data []byte) *syncx.Future[proto.RecordID] {
	fut := syncx.NewFuture[proto.RecordID]()

	ok := w.ring.TryEnqueue(ringEntry{
		data:   data,
		future: fut,
	})
	if !ok {
		fut.Complete(0, errors.New("ring buffer full"))
	}

	return fut
}

func (w *Writer) loop() {
	ticker := time.NewTicker(w.cfg.FlushInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			w.flush()
		case <-w.stop:
			w.flush()
			return
		default:
			w.drain()
		}
	}
}

func (w *Writer) flush() {
	if len(w.memBuf) == 0 {
		return
	}

	_, err := w.segment.file.Write(w.memBuf)
	if err == nil {
		err = w.segment.file.Sync()
	}

	w.segment.offset += uint32(len(w.memBuf))
	w.segment.bytes += int64(len(w.memBuf))

	for _, p := range w.pending {
		p.fut.Complete(p.value, err)
	}

	w.memBuf = w.memBuf[:0]
	w.pending = w.pending[:0]
}

func (w *Writer) rotate() {
	_ = w.segment.file.Close()
	w.segID++

	seg, err := OpenSegment(w.cfg.Dir, w.segID)
	if err != nil {
		panic(err)
	}
	w.segment = seg
}

func (w *Writer) drain() {
	for {
		e, ok := w.ring.Dequeue()
		if !ok {
			return
		}

		if w.segment.bytes+int64(len(e.data)) > w.cfg.MaxSegmentSize {
			w.flush()
			w.rotate()
		}

		offset := uint32(len(w.memBuf))
		w.memBuf = append(w.memBuf, e.data...)

		recordID := proto.NewRecordID(
			w.segment.id,
			w.segment.offset+offset,
		)

		w.pending = append(w.pending, pendingWrite{
			fut:   e.future,
			value: recordID,
		})

		if len(w.memBuf) >= w.cfg.MaxBatchBytes {
			w.flush()
			return
		}
	}
}

func (w *Writer) Close() {
	close(w.stop)
}
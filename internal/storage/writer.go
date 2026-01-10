package storage

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"time"

	"github.com/x4D40/quill/internal/syncx"
)


type ringEntry struct {
	topic  []byte
	data   []byte
	future *syncx.Future[RecordID]
}

type pendingWrite struct {
	fut   *syncx.Future[RecordID]
	value RecordID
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

func (w *Writer) Write(topic, data []byte) *syncx.Future[RecordID] {
	fut := syncx.NewFuture[RecordID]()

	ok := w.ring.TryEnqueue(ringEntry{
		topic:  topic,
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

func serializeRow(topic []byte, payload []byte) []byte {
	topicLen := len(topic)
	payloadLen := len(payload)

	crcBuf := make([]byte, 2+topicLen+payloadLen)
	binary.BigEndian.PutUint16(crcBuf[0:2], uint16(topicLen))
	copy(crcBuf[2:2+topicLen], topic)
	copy(crcBuf[2+topicLen:], payload)

	crc := crc32.ChecksumIEEE(crcBuf)

	totalLen := 4 + len(crcBuf) // CRC(4) + topicLen+topic+payload

	buf := make([]byte, 4+totalLen)
	binary.BigEndian.PutUint32(buf[0:4], uint32(totalLen)) // length
	binary.BigEndian.PutUint32(buf[4:8], crc)              // crc
	copy(buf[8:], crcBuf)                                  // topic + payload

	return buf
}

func (w *Writer) drain() {
	for {
		e, ok := w.ring.Dequeue()
		if !ok {
			return
		}

		serialized := serializeRow(e.topic, e.data)

		if w.segment.bytes+int64(len(serialized)) > w.cfg.MaxSegmentSize {
			w.flush()
			w.rotate()
		}

		offset := uint32(len(w.memBuf))
		w.memBuf = append(w.memBuf, serialized...)

		recordID := MakeRecordID(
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
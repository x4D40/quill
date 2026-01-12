package proto

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
)

var (
	ErrCrcMismatch   = errors.New("record CRC mismatch")
	ErrRecordTooLarge = errors.New("record too large for single message")
)

const (
	// Max size of a *single record* on the wire
	MaxRecordSize = 512 * 1024 // 512 KB
)

// --------------------
// RecordID
// --------------------

type RecordID uint64

func NewRecordID(segmentID, offset uint32) RecordID {
	return RecordID(uint64(segmentID)<<32 | uint64(offset))
}

// --------------------
// Record
// --------------------

type Record struct {
	ID      RecordID
	Topic   []byte
	Payload []byte
}

func NewRecord(id RecordID, topic, payload []byte) *Record {
	return &Record{
		ID:      id,
		Topic:   topic,
		Payload: payload,
	}
}

// Size returns the exact serialized size of the record.
func (r *Record) Size() int {
	// topicLen u16 + topic + payloadLen u32 + payload + crc32 u32
	return 2 + len(r.Topic) + 4 + len(r.Payload) + 4
}

// Marshal writes the record into buf.
// CRC covers: topicLen + topic + payloadLen + payload
func (r *Record) Marshal(buf []byte) (int, error) {
	totalLen := r.Size()

	if totalLen > MaxRecordSize {
		return 0, ErrRecordTooLarge
	}
	if len(buf) < totalLen {
		return 0, io.ErrShortBuffer
	}

	offset := 0

	// topicLen
	binary.BigEndian.PutUint16(buf[offset:], uint16(len(r.Topic)))
	offset += 2

	// topic
	copy(buf[offset:], r.Topic)
	offset += len(r.Topic)

	// payloadLen
	binary.BigEndian.PutUint32(buf[offset:], uint32(len(r.Payload)))
	offset += 4

	// payload
	copy(buf[offset:], r.Payload)
	offset += len(r.Payload)

	// CRC over everything so far
	crc := crc32.NewIEEE()
	crc.Write(buf[:offset])
	binary.BigEndian.PutUint32(buf[offset:], crc.Sum32())
	offset += 4

	return offset, nil
}

// Unmarshal parses a record from buf.
// Allocates Topic and Payload (broker does NOT use this path).
func (r *Record) Unmarshal(buf []byte) (int, error) {
	if len(buf) < 2+4+4 {
		return 0, io.ErrUnexpectedEOF
	}

	offset := 0

	topicLen := int(binary.BigEndian.Uint16(buf[offset:]))
	offset += 2

	if len(buf[offset:]) < topicLen+4+4 {
		return 0, io.ErrUnexpectedEOF
	}

	r.Topic = make([]byte, topicLen)
	copy(r.Topic, buf[offset:offset+topicLen])
	offset += topicLen

	payloadLen := int(binary.BigEndian.Uint32(buf[offset:]))
	offset += 4

	if len(buf[offset:]) < payloadLen+4 {
		return 0, io.ErrUnexpectedEOF
	}

	r.Payload = make([]byte, payloadLen)
	copy(r.Payload, buf[offset:offset+payloadLen])
	offset += payloadLen

	crcGot := binary.BigEndian.Uint32(buf[offset:])
	offset += 4

	crc := crc32.NewIEEE()
	crc.Write(buf[:offset-4])

	if crc.Sum32() != crcGot {
		return 0, ErrCrcMismatch
	}

	return offset, nil
}

// --------------------
// Record batch → Publish payload
// --------------------

// SerializeRecords packs records into a PublishMessage payload.
// Layout:
//   recordCount u16
//   repeated records...
//
// Returns payload bytes and number of records that fit.
func SerializeRecords(records []*Record) ([]byte, int, error) {
	// Reserve 2 bytes for recordCount
	payload := make([]byte, 2, MaxMessageSize)
	count := 0

	for _, r := range records {
		recSize := r.Size()

		// Record can never fit in a message
		if recSize+2 > MaxMessageSize {
			return nil, count, ErrRecordTooLarge
		}

		// Does it fit in this batch?
		if len(payload)+recSize > MaxMessageSize {
			break
		}

		start := len(payload)
		payload = payload[:start+recSize]

		if _, err := r.Marshal(payload[start:]); err != nil {
			return nil, count, err
		}

		count++
	}

	// Write recordCount
	binary.BigEndian.PutUint16(payload[:2], uint16(count))

	return payload, count, nil
}

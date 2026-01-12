package proto_test

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"testing"

	"github.com/x4D40/quill/pkg/proto"
)

// ---- RecordID ----

func TestRecordID(t *testing.T) {
	segID := uint32(0x12345678)
	offset := uint32(0x87654321)

	id := proto.NewRecordID(segID, offset)
	gotSegID := uint32(id >> 32)
	gotOffset := uint32(id)

	if gotSegID != segID {
		t.Errorf("expected segmentID %08x, got %08x", segID, gotSegID)
	}
	if gotOffset != offset {
		t.Errorf("expected offset %08x, got %08x", offset, gotOffset)
	}
}

// ---- Record Marshal/Unmarshal ----

func TestRecord_Marshal_Unmarshal(t *testing.T) {
	rec := &proto.Record{
		Topic:   []byte("foo"),
		Payload: []byte("hello world"),
	}

	buf := make([]byte, 1024)
	n, err := rec.Marshal(buf)
	if err != nil {
		t.Fatalf("Marshal failed: %v", err)
	}

	var rec2 proto.Record
	read, err := rec2.Unmarshal(buf[:n])
	if err != nil {
		t.Fatalf("Unmarshal failed: %v", err)
	}
	if read != n {
		t.Errorf("expected bytes read %d, got %d", n, read)
	}

	if !bytes.Equal(rec.Topic, rec2.Topic) {
		t.Errorf("topic mismatch: %v vs %v", rec.Topic, rec2.Topic)
	}
	if !bytes.Equal(rec.Payload, rec2.Payload) {
		t.Errorf("payload mismatch: %v vs %v", rec.Payload, rec2.Payload)
	}

	// Validate CRC
	crc := binary.BigEndian.Uint32(buf[n-4:])
	crcCalc := crc32.ChecksumIEEE(buf[:n-4])
	if crc != crcCalc {
		t.Errorf("CRC mismatch: got %08x, expected %08x", crc, crcCalc)
	}
}

// ---- SerializeRecords / NewPublishMessageFromRecords ----

func TestSerializeRecords_Basic(t *testing.T) {
	records := []*proto.Record{
		{Topic: []byte("a"), Payload: []byte("hello")},
		{Topic: []byte("bb"), Payload: []byte("xyz")},
		{Topic: []byte("ccc"), Payload: []byte("data123")},
	}

	payload, count, err := proto.SerializeRecords(records)
	if err != nil {
		t.Fatalf("SerializeRecords failed: %v", err)
	}
	if count != 3 {
		t.Errorf("expected 3 records to fit, got %d", count)
	}

	// First 2 bytes = recordCount
	recCount := binary.BigEndian.Uint16(payload[:2])
	if recCount != 3 {
		t.Errorf("recordCount mismatch: got %d, expected 3", recCount)
	}

	// Validate we can unmarshal all records
	offset := 2
	for i, r := range records {
		var rec proto.Record
		n, err := rec.Unmarshal(payload[offset:])
		if err != nil {
			t.Fatalf("Unmarshal record %d failed: %v", i, err)
		}
		offset += n

		if !bytes.Equal(rec.Topic, r.Topic) {
			t.Errorf("record %d topic mismatch: %v vs %v", i, rec.Topic, r.Topic)
		}
		if !bytes.Equal(rec.Payload, r.Payload) {
			t.Errorf("record %d payload mismatch: %v vs %v", i, rec.Payload, r.Payload)
		}
	}
}

func TestSerializeRecords_MaxSize(t *testing.T) {
	// Make a record almost as big as maxMessageSize
	largePayload := make([]byte, proto.MaxMessageSize-2-10) // 2 bytes recordCount, 10 bytes overhead
	rec := &proto.Record{Topic: []byte("X"), Payload: largePayload}

	_, count, err := proto.SerializeRecords([]*proto.Record{rec})
	if err != nil {
		t.Fatalf("SerializeRecords failed: %v", err)
	}
	if count != 1 {
		t.Errorf("expected 1 record to fit, got %d", count)
	}

	// Adding any more records should not fit
	_, count2, err := proto.SerializeRecords([]*proto.Record{rec, rec})
	if err != nil && err != proto.ErrRecordTooLarge {
		t.Errorf("expected ErrRecordTooLarge or truncated count, got %v", err)
	}
	if count2 != 1 {
		t.Errorf("expected only 1 record to fit, got %d", count2)
	}
}

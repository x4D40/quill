package proto_test

import (
	"encoding/binary"
	"io"
	"testing"

	"github.com/x4D40/quill/pkg/proto"
)

func TestMessageUnmarshal_Valid(t *testing.T) {
	buf := []byte{
		0x01,                   // op
		0x00, 0x00, 0x00, 0x08, // msgLen = 12 bytes
		0x00, 0x00, 0x00, 0x42, // txnID = 66
		'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', // payload
	}

	var msg proto.Message
	if err := msg.Unmarshal(buf); err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if msg.Op != proto.OpPublish {
		t.Errorf("expected OpPublish (1), got %d", msg.Op)
	}

	if msg.TxnID != 66 {
		t.Errorf("expected TxnID 66, got %d", msg.TxnID)
	}

	expectedPayload := []byte("abcdefgh")
	if string(msg.Payload) != string(expectedPayload) {
		t.Errorf("expected payload %v, got %v", expectedPayload, msg.Payload)
	}
}

func TestMessageUnmarshal_TooShort(t *testing.T) {
	buf := []byte{0x01, 0x00, 0x00} // clearly too short

	var msg proto.Message
	err := msg.Unmarshal(buf)
	if err != proto.ErrMessageTooShort {
		t.Fatalf("expected ErrMessageTooShort, got %v", err)
	}
}

func TestMessageUnmarshal_Truncated(t *testing.T) {
	// msgLen says 12, but we only provide 8 bytes after header
	buf := []byte{
		0x01,                   // op
		0x00, 0x00, 0x00, 0x0C, // msgLen = 12
		0x00, 0x00, 0x00, 0x42, // txnID
		'a', 'b', 'c', 'd',     // only 4 payload bytes (should be 8)
	}

	var msg proto.Message
	err := msg.Unmarshal(buf)
	if err != proto.ErrMsgLenMismatch {
		t.Fatalf("expected ErrMsgLenMismatch, got %v", err)
	}
}

func TestMessageUnmarshal_UnknownOp(t *testing.T) {
	buf := []byte{
		0xFF,                   // invalid op (not defined in enum)
		0x00, 0x00, 0x00, 0x04, // msgLen = 4 bytes (txnID only)
		0x00, 0x00, 0x00, 0x00, // txnID
	}

	var msg proto.Message
	err := msg.Unmarshal(buf)
	if err != proto.ErrUnknownOp {
		t.Fatalf("expected ErrUnknownOp, got %v", err)
	}
}

func TestPublishMessageUnmarshal_Valid(t *testing.T) {
	// Build a fake Message with 2 records (opaque)
	payload := []byte{
		0x00, 0x02, // recordCount = 2
		'a', 'b', 'c', // record 1
		'd', 'e', 'f', // record 2
	}

	msg := &proto.Message{
		Op:      proto.OpPublish,
		TxnID:   42,
		Payload: payload,
	}

	var pub proto.PublishMessage
	if err := pub.Unmarshal(msg); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if pub.Op != proto.OpPublish {
		t.Errorf("expected OpPublish, got %v", pub.Op)
	}
	if pub.TxnID != 42 {
		t.Errorf("expected txnID 42, got %v", pub.TxnID)
	}
	if pub.RecordCount != 2 {
		t.Errorf("expected recordCount 2, got %v", pub.RecordCount)
	}
	if len(pub.Payload) != 6 { // 6 bytes of record data
		t.Errorf("expected payload len 6, got %v", len(pub.Payload))
	}
}

func TestPublishMessageUnmarshal_InvalidOp(t *testing.T) {
	msg := &proto.Message{
		Op:      proto.OpOk, // not Publish
		TxnID:   1,
		Payload: []byte{0x00, 0x01},
	}

	var pub proto.PublishMessage
	err := pub.Unmarshal(msg)
	if err != proto.ErrOpMismatch {
		t.Fatalf("expected ErrOpMismatch, got %v", err)
	}
}

func TestPublishMessageUnmarshal_ShortPayload(t *testing.T) {
	msg := &proto.Message{
		Op:      proto.OpPublish,
		TxnID:   1,
		Payload: []byte{0x00}, // too short for recordCount
	}

	var pub proto.PublishMessage
	err := pub.Unmarshal(msg)
	if err != proto.ErrMessageTooShort {
		t.Fatalf("expected ErrMessageTooShort, got %v", err)
	}
}

func TestPublishMessageUnmarshal_ZeroCopy(t *testing.T) {
	// Construct a Message with 2 records (opaque)
	payload := []byte{
		0x00, 0x02, // recordCount = 2
		'a', 'b', 'c', // record 1
		'd', 'e', 'f', // record 2
	}

	msg := &proto.Message{
		Op:      proto.OpPublish,
		TxnID:   42,
		Payload: payload,
	}

	var pub proto.PublishMessage
	if err := pub.Unmarshal(msg); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// pub.Payload should point into the same underlying array as msg.Payload
	if &pub.Payload[0] != &msg.Payload[2] {
		t.Errorf("payload is not zero-copy: expected starting at %p, got %p",
			&msg.Payload[2], &pub.Payload[0])
	}

	// Modify pub.Payload and ensure it affects msg.Payload (sanity check)
	pub.Payload[0] = 'X'
	if msg.Payload[2] != 'X' {
		t.Errorf("modifying pub.Payload did not affect msg.Payload")
	}
}


func TestPublishMessage_Write_Valid(t *testing.T) {
	payload := []byte{'a', 'b', 'c', 'd'}
	pub := &proto.PublishMessage{
		Op:          proto.OpPublish,
		TxnID:       123,
		RecordCount: 2,
		Payload:     payload,
	}

	buf := make([]byte, 1024) // large enough
	n, err := pub.Write(buf)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	offset := 0

	// Check Op
	if buf[offset] != byte(proto.OpPublish) {
		t.Errorf("expected OpPublish, got %v", buf[offset])
	}
	offset++

	// Check msgLen
	msgLen := binary.BigEndian.Uint32(buf[offset:])
	expectedLen := uint32(2 + len(payload))
	if msgLen != expectedLen {
		t.Errorf("expected msgLen %v, got %v", expectedLen, msgLen)
	}
	offset += 4

	// Check TxnID
	txnID := binary.BigEndian.Uint32(buf[offset:])
	if txnID != pub.TxnID {
		t.Errorf("expected TxnID %v, got %v", pub.TxnID, txnID)
	}
	offset += 4

	// Check recordCount
	rc := binary.BigEndian.Uint16(buf[offset:])
	if rc != pub.RecordCount {
		t.Errorf("expected recordCount %v, got %v", pub.RecordCount, rc)
	}
	offset += 2

	// Check payload
	if string(buf[offset:offset+len(payload)]) != string(payload) {
		t.Errorf("payload mismatch")
	}

	if n != offset+len(payload) {
		t.Errorf("expected written length %v, got %v", offset+len(payload), n)
	}
}

func TestPublishMessage_Write_ShortBuffer(t *testing.T) {
	payload := []byte{'a', 'b', 'c'}
	pub := &proto.PublishMessage{
		Op:          proto.OpPublish,
		TxnID:       1,
		RecordCount: 1,
		Payload:     payload,
	}

	buf := make([]byte, 5) // intentionally too small
	n, err := pub.Write(buf)
	if err != io.ErrShortBuffer {
		t.Fatalf("expected io.ErrShortBuffer, got %v", err)
	}
	if n != 0 {
		t.Errorf("expected n=0 on short buffer, got %v", n)
	}
}

func TestPublishMessage_Write_ZeroCopy(t *testing.T) {
	payload := []byte{'x', 'y', 'z'}
	pub := &proto.PublishMessage{
		Op:          proto.OpPublish,
		TxnID:       99,
		RecordCount: 1,
		Payload:     payload,
	}

	buf := make([]byte, 1024)
	_, err := pub.Write(buf)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Modify payload after write
	pub.Payload[0] = 'A'
	if payload[0] != 'A' {
		t.Errorf("expected zero-copy, payload not shared")
	}
}
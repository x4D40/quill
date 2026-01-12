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

	if pub.Op() != proto.OpPublish {
	t.Errorf("expected OpPublish, got %v", pub.Op())
	}
	if pub.TxnID() != 42 {
		t.Errorf("expected txnID 42, got %v", pub.TxnID())
	}
	if pub.RecordCount() != 2 {
		t.Errorf("expected recordCount 2, got %v", pub.RecordCount())
	}
	if len(pub.Payload()) != 6 {
		t.Errorf("expected payload len 6, got %v", len(pub.Payload()))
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
	raw := []byte{
		0x00, 0x02, // recordCount = 2
		'a', 'b', 'c', // record 1
		'd', 'e', 'f', // record 2
	}

	msg := &proto.Message{
		Op:      proto.OpPublish,
		TxnID:   42,
		Payload: raw,
	}

	var pub proto.PublishMessage
	if err := pub.Unmarshal(msg); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	payload := pub.Payload()

	if &payload[0] != &msg.Payload[2] {
		t.Errorf("payload is not zero-copy")
	}

	payload[0] = 'X'
	if msg.Payload[2] != 'X' {
		t.Errorf("modifying payload did not affect msg.Payload")
	}
}


func TestPublishMessage_Write_Valid(t *testing.T) {
	payload := []byte{'a', 'b', 'c', 'd'}
	pub := proto.NewPublishMessage(123, 2, payload)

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
	if txnID != pub.TxnID() {
		t.Errorf("expected TxnID %v, got %v", pub.TxnID(), txnID)
	}
	offset += 4

	// Check recordCount
	rc := binary.BigEndian.Uint16(buf[offset:])
	if rc != pub.RecordCount() {
		t.Errorf("expected recordCount %v, got %v", pub.RecordCount(), rc)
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
	pub := proto.NewPublishMessage(1, 1, payload)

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
	raw := []byte{'x', 'y', 'z'}
	pub := proto.NewPublishMessage(99, 1, raw)

	buf := make([]byte, 1024)
	_, err := pub.Write(buf)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	payload := pub.Payload()
	// Modify payload after write
	payload[0] = 'A'
	if payload[0] != 'A' {
		t.Errorf("expected zero-copy, payload not shared")
	}
}

func TestPublishMessage_Write_TooLarge(t *testing.T) {
	// Build a payload slightly larger than maxMessageSize
	payload := make([]byte, proto.MaxMessageSize+1-2) // 2 bytes for recordCount
	pub := proto.NewPublishMessage(1, 1, payload)

	buf := make([]byte, proto.MaxMessageSize+10) // large enough buffer

	_, err := pub.Write(buf)
	if err == nil {
		t.Fatal("expected error for message exceeding max size, got nil")
	}

	if err != proto.ErrMsgTooLarge {
		t.Fatalf("expected proto.ErrMsgTooLarge for oversized message, got %v", err)
	}
}

func TestPublishMessage_Write_MaxSizeBoundary(t *testing.T) {
	// Payload size = maxMessageSize - header
	payload := make([]byte, proto.MaxMessageSize-11)
	pub := proto.NewPublishMessage(42, 1, payload)

	buf := make([]byte, proto.MaxMessageSize)

	n, err := pub.Write(buf)
	if err != nil {
		t.Fatalf("unexpected error writing max-size message: %v", err)
	}

	// The number of bytes written should exactly match maxMessageSize
	if n != proto.MaxMessageSize {
		t.Fatalf("expected written bytes %d, got %d", proto.MaxMessageSize, n)
	}
}

func TestOkMessageUnmarshal_Valid(t *testing.T) {
	msg := &proto.Message{
		Op:    proto.OpOk,
		TxnID: 12345,
	}

	var ok proto.OkMessage
	if err := ok.Unmarshal(msg); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if ok.Op() != proto.OpOk {
		t.Errorf("expected OpOk, got %v", ok.Op())
	}

	if ok.TxnID() != 12345 {
		t.Errorf("expected TxnID 12345, got %v", ok.TxnID())
	}
}

func TestOkMessageUnmarshal_IgnoresPayload(t *testing.T) {
	msg := &proto.Message{
		Op:      proto.OpOk,
		TxnID:   7,
		Payload: []byte("ignored"),
	}

	var ok proto.OkMessage
	if err := ok.Unmarshal(msg); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if ok.TxnID() != 7 {
		t.Errorf("expected TxnID 7, got %v", ok.TxnID())
	}
}

func TestOkMessage_Write_Valid(t *testing.T) {
	var ok proto.OkMessage = 99

	buf := make([]byte, 64)
	n, err := ok.Write(buf)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	offset := 0

	// op
	if buf[offset] != byte(proto.OpOk) {
		t.Fatalf("expected OpOk, got %v", buf[offset])
	}
	offset++

	// msgLen
	msgLen := binary.BigEndian.Uint32(buf[offset:])
	if msgLen != 0 {
		t.Fatalf("expected msgLen 0, got %v", msgLen)
	}
	offset += 4

	// txnID
	txnID := binary.BigEndian.Uint32(buf[offset:])
	if txnID != 99 {
		t.Fatalf("expected txnID 99, got %v", txnID)
	}
	offset += 4

	if n != offset {
		t.Fatalf("expected n=%v, got %v", offset, n)
	}
}

func TestOkMessage_Write_ShortBuffer(t *testing.T) {
	var ok proto.OkMessage = 1

	buf := make([]byte, 3) // too small
	n, err := ok.Write(buf)

	if err != io.ErrShortBuffer {
		t.Fatalf("expected io.ErrShortBuffer, got %v", err)
	}
	if n != 0 {
		t.Fatalf("expected n=0, got %v", n)
	}
}

func TestOkMessage_ImplementsWireMessage(t *testing.T) {
	var _ proto.WireMessage = (*proto.OkMessage)(nil)
}


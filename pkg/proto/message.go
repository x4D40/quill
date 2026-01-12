package proto

import (
	"encoding/binary"
	"errors"
	"io"
)

const (
	MaxMessageSize = 512 * 1024 // 512 KB per single message/record batch
)

// Op defines the type of a Message
type Op uint8

// List of message operations
const (
	OpOk Op = iota
	OpPublish
	OpNotify
	OpSubscribe
	OpFetch
	OpAck
)

type WireMessage interface {
	Op() Op
	TxnID() uint32
	Write(buf []byte) (n int, err error)
}

// --------------------
// Envelope
// --------------------

type Message struct {
	Op      Op
	TxnID   uint32
	Payload []byte // zero-copy slice
}

// Errors
var (
	ErrMessageTooShort = errors.New("message too short to parse envelope")
	ErrMsgLenMismatch  = errors.New("msgLen does not match actual payload length")
	ErrUnknownOp       = errors.New("unknown op")
	ErrOpMismatch      = errors.New("opcode mismatch")
	ErrMsgTooLarge 		 = errors.New("message too large")
)

// Unmarshal parses the Message envelope.
// Layout: [op u8][msgLen u32][txnID u32][payload...]
func (m *Message) Unmarshal(buf []byte) error {
	if len(buf) < 1+4+4 {
		return ErrMessageTooShort
	}

	op := Op(buf[0])
	switch op {
	case OpPublish, OpNotify, OpSubscribe, OpFetch, OpAck, OpOk:
	default:
		return ErrUnknownOp
	}

	msgLen := binary.BigEndian.Uint32(buf[1:5])
	if len(buf[9:]) < int(msgLen) {
		return ErrMsgLenMismatch
	}

	m.Op = op
	m.TxnID = binary.BigEndian.Uint32(buf[5:9])
	m.Payload = buf[9 : 9+msgLen]
	return nil
}

// --------------------
// Publish
// --------------------

type PublishMessage struct {
	txnID       uint32
	recordCount uint16
	payload     []byte
}

func NewPublishMessage(txnID uint32, recordCount uint16, payload []byte) PublishMessage {
	return PublishMessage{
		txnID:       txnID,
		recordCount: recordCount,
		payload:     payload,
	}
}

func (p *PublishMessage) Op() Op {
	return OpPublish
}

func (p *PublishMessage) TxnID() uint32 {
	return p.txnID
}

func (p *PublishMessage) RecordCount() uint16 {
	return p.recordCount
}

func (p *PublishMessage) Payload() []byte {
	return p.payload
}

func (p *PublishMessage) Unmarshal(msg *Message) error {
	if msg.Op != OpPublish {
		return ErrOpMismatch
	}
	if len(msg.Payload) < 2 {
		return ErrMessageTooShort
	}

	p.txnID = msg.TxnID
	p.recordCount = binary.BigEndian.Uint16(msg.Payload[:2])
	p.payload = msg.Payload[2:]
	return nil
}

func (p *PublishMessage) Write(buf []byte) (n int, err error) {
	msgLen := 2 + len(p.payload) // 2 bytes for recordCount + payload

	if msgLen > MaxMessageSize {
		return 0, ErrMsgTooLarge
	}

	totalLen := 1 + 4 + 4 + msgLen // op + msgLen + txnID + payload
	if len(buf) < totalLen {
		return 0, io.ErrShortBuffer
	}

	offset := 0
	buf[offset] = byte(OpPublish)
	offset++

	binary.BigEndian.PutUint32(buf[offset:], uint32(msgLen))
	offset += 4

	binary.BigEndian.PutUint32(buf[offset:], p.txnID)
	offset += 4

	binary.BigEndian.PutUint16(buf[offset:], p.recordCount)
	offset += 2

	copy(buf[offset:], p.payload)
	offset += len(p.payload)

	return offset, nil
}

// --------------------
// OK
// --------------------

type OkMessage uint32

func NewOkMessage(txnID uint32) OkMessage {
	return OkMessage(txnID)
}

func (o *OkMessage) Unmarshal(msg *Message) error {
	*o = OkMessage(msg.TxnID)

	return nil
}

func (o *OkMessage) Op() Op {
	return OpOk
}

func (o *OkMessage) TxnID() uint32 {
	return uint32(*o)
}

func (o *OkMessage) Write(buf []byte) (n int, err error) {
	const msgLen = 0
	const totalLen = 1 + 4 + 4

	if len(buf) < totalLen {
		return 0, io.ErrShortBuffer
	}

	offset := 0
	buf[offset] = byte(OpOk)
	offset++

	binary.BigEndian.PutUint32(buf[offset:], msgLen)
	offset += 4

	binary.BigEndian.PutUint32(buf[offset:], uint32(*o))
	offset += 4

	return offset, nil
}

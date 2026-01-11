package proto

import (
	"encoding/binary"
	"errors"
	"io"
)

// Op defines the type of a Message
type Op uint8

// List of message operations
const (
	OpOk Op = 	iota
	OpPublish  	// producer → broker
	OpNotify   	// broker → consumer
	OpSubscribe // consumer → broker
	OpFetch     // consumer → broker
	OpAck       // consumer → broker
)

type MessageWriter interface {
	Op() Op
	TxnID() uint32
	Write(buf []byte) (n int, err error)
}

// Message represents a generic wire message envelope
type Message struct {
	Op      Op     // operation type
	TxnID   uint32 // transaction ID (0 = no reply expected)
	Payload []byte // rest of the message
}

// Errors
var (
	ErrMessageTooShort = errors.New("message too short to parse envelope")
	ErrMsgLenMismatch  = errors.New("msgLen does not match actual payload length")
	ErrUnknownOp       = errors.New("unknown op")
	ErrOpMismatch 		 = errors.New("opcode mismatch")
)

// Unmarshal parses the Message from buf and fills the receiver.
// Expects layout: [op u8][msgLen u32][txnID u32][payload...]
func (m *Message) Unmarshal(buf []byte) error {
	// Minimum length = op(1) + msgLen(4) + txnID(4)
	if len(buf) < 1+4+4 {
		return ErrMessageTooShort
	}

	op := Op(buf[0])
	switch op {
	case OpPublish, OpNotify, OpSubscribe, OpFetch, OpAck:
		// valid
	default:
		return ErrUnknownOp
	}
	m.Op = op

	msgLen := binary.BigEndian.Uint32(buf[1:5])

	// Ensure buffer contains entire payload
	if len(buf[9:]) < int(msgLen) {
		return ErrMsgLenMismatch
	}

	m.TxnID = binary.BigEndian.Uint32(buf[5:9])
	m.Payload = buf[9 : 9+msgLen] // zero-copy slice

	return nil
}

// PUBLISH

type PublishMessage struct {
	Op          Op
	TxnID       uint32
	RecordCount uint16
	Payload     []byte // raw bytes of all records; opaque to broker
}

func (p *PublishMessage) Unmarshal(msg *Message) error {
	if msg.Op != OpPublish {
		return ErrOpMismatch
	}
	if len(msg.Payload) < 2 { // at least recordCount
		return ErrMessageTooShort
	}

	p.Op = msg.Op
	p.TxnID = msg.TxnID
	p.RecordCount = binary.BigEndian.Uint16(msg.Payload[:2])
	p.Payload = msg.Payload[2:] // the rest is opaque records
	return nil
}

func (p *PublishMessage) Write(buf []byte) (n int, err error) {
	msgLen := 2 + len(p.Payload)
	totalLen := 1 + 4 + 4 + msgLen
	if len(buf) < totalLen {
			return 0, io.ErrShortBuffer
	}

	offset := 0
	buf[offset] = byte(p.Op)
	offset++
	binary.BigEndian.PutUint32(buf[offset:], uint32(msgLen))
	offset += 4
	binary.BigEndian.PutUint32(buf[offset:], p.TxnID)
	offset += 4
	binary.BigEndian.PutUint16(buf[offset:], p.RecordCount)
	offset += 2
	copy(buf[offset:], p.Payload)
	offset += len(p.Payload)

	return offset, nil
}

// OK

type OkMessage struct {
	Op		Op
	TxnID	uint32
}

func (o *OkMessage) Write(buf []byte) (n int, err error) {
	const msgLen = 0 // OK message has no body
	const totalLen = 1 + 4 + 4 // op + msgLen u32 + txnID

	if len(buf) < totalLen {
		return 0, io.ErrShortBuffer
	}

	offset := 0

	// op
	buf[offset] = byte(o.Op)
	offset++

	// msgLen (always 0)
	binary.BigEndian.PutUint32(buf[offset:], msgLen)
	offset += 4

	// txnID
	binary.BigEndian.PutUint32(buf[offset:], o.TxnID)
	offset += 4

	return offset, nil
}
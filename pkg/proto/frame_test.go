package proto_test

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"io"
	"net"
	"testing"

	"github.com/x4D40/quill/pkg/proto"
)

func TestWriteFrame(t *testing.T) {
	// Use net.Pipe to simulate a connection
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()

	// Sample pre-serialized messages
	msg1 := []byte{0x01, 0x02, 0x03}
	msg2 := []byte{0x04, 0x05, 0x06, 0x07}
	messages := [][]byte{msg1, msg2}

	// Write frame in a separate goroutine
	go func() {
		if err := proto.WriteFrame(client, messages); err != nil {
			t.Errorf("WriteFrame error: %v", err)
		}
	}()

	// Read the frame header first
	var frameLen uint32
	if err := binary.Read(server, binary.BigEndian, &frameLen); err != nil {
		t.Fatalf("Failed to read frameLen: %v", err)
	}

	header := make([]byte, frameLen)
	if _, err := io.ReadFull(server, header); err != nil {
		t.Fatalf("Failed to read frame body: %v", err)
	}

	// Parse header fields
	flags := binary.BigEndian.Uint16(header[0:2])
	msgCount := binary.BigEndian.Uint16(header[2:4])

	if msgCount != 2 {
		t.Fatalf("Expected msgCount 2, got %d", msgCount)
	}

	// Extract messages and CRC
	remaining := header[4:]
	crcOffset := len(remaining) - 4
	payload := remaining[:crcOffset]
	crcGot := binary.BigEndian.Uint32(remaining[crcOffset:])

	// Recompute CRC
	crc := crc32.NewIEEE()
	crc.Write(header[0:4]) // flags + msgCount
	crc.Write(payload)
	crcExpected := crc.Sum32()

	if crcGot != crcExpected {
		t.Fatalf("CRC mismatch: got %08x, expected %08x", crcGot, crcExpected)
	}

	// Now split payload into original messages (since we know lengths)
	// Simple test: concatenated msg1 + msg2
	expectedPayload := append(msg1, msg2...)
	if !bytes.Equal(payload, expectedPayload) {
		t.Fatalf("Payload mismatch: got %v, expected %v", payload, expectedPayload)
	}

	t.Logf("Frame OK: frameLen=%d, flags=%d, msgCount=%d, crc=%08x",
		frameLen, flags, msgCount, crcGot)
}

func TestWriteFrame_TooManyMessages(t *testing.T) {
	messages := make([][]byte, proto.MaxMessagesPerFrame+1)
	for i := range messages {
		messages[i] = []byte{0x01}
	}

	err := proto.WriteFrame(nil, messages)
	if err != proto.ErrTooManyMessages {
		t.Fatalf("expected ErrTooManyMessages, got %v", err)
	}
}

func TestWriteFrame_FrameTooLarge(t *testing.T) {
	msg := make([]byte, proto.MaxFrameSize) // bigger than 1 MB
	err := proto.WriteFrame(nil, [][]byte{msg})
	if err != proto.ErrFrameTooLarge {
		t.Fatalf("expected ErrFrameTooLarge, got %v", err)
	}
}

func TestWriteFrame_EmptyMessages(t *testing.T) {
	err := proto.WriteFrame(nil, [][]byte{})
	if err != nil {
		t.Fatalf("expected nil error for empty messages, got %v", err)
	}
}

type partialWriter struct {
	buf []byte
	fail bool
}

func (p *partialWriter) Write(b []byte) (int, error) {
	if p.fail {
		return 0, io.ErrUnexpectedEOF
	}
	n := len(b)/2 + 1 // write only half + 1
	if n > len(b) {
		n = len(b)
	}
	p.buf = append(p.buf, b[:n]...)
	return n, nil
}

func (p *partialWriter) Close() error { return nil }

func TestWriteFrame_PartialWrite(t *testing.T) {
	msg := []byte{0x01, 0x02, 0x03}
	conn := &partialWriter{}

	err := proto.WriteFrame(conn, [][]byte{msg})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Check that the data was written eventually
	if len(conn.buf) == 0 {
		t.Fatalf("expected some data written, got 0")
	}
}

func TestWriteFrame_CRCMismatch(t *testing.T) {
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()

	msg := []byte{0x01, 0x02, 0x03}

	go proto.WriteFrame(client, [][]byte{msg})

	var frameLen uint32
	if err := binary.Read(server, binary.BigEndian, &frameLen); err != nil {
		t.Fatalf("failed to read frameLen: %v", err)
	}

	header := make([]byte, frameLen)
	if _, err := io.ReadFull(server, header); err != nil {
		t.Fatalf("failed to read frame body: %v", err)
	}

	// corrupt the payload
	header[len(header)-1] ^= 0xFF

	// recompute CRC
	payload := header[:len(header)-4]
	crcGot := binary.BigEndian.Uint32(header[len(header)-4:])
	crc := crc32.NewIEEE()
	crc.Write(payload)
	if crcGot == crc.Sum32() {
		t.Fatalf("expected CRC mismatch, got match")
	}
}

func TestWriteFrame_MaxFrameSize(t *testing.T) {
	
	payloadLen := proto.MaxFrameSize - 12
	msg := make([]byte, payloadLen)

	buf := &bytes.Buffer{}
	err := proto.WriteFrame(buf, [][]byte{msg})
	if err != nil {
		t.Fatalf("expected frame to fit, got %v", err)
	}

	if buf.Len() != proto.MaxFrameSize {
		t.Errorf("expected buffer size %d, got %d", proto.MaxFrameSize, buf.Len())
	}
}

func TestWriteFrame_Boundary(t *testing.T) {
	// simulate connection
	r, w := io.Pipe()
	defer r.Close()
	defer w.Close()

	// fill messages to hit exactly MaxFrameSize
	// frameLen = flags(2) + msgCount(2) + messages + crc32(4)
	// total bytes = frameLen + 4 (frameLen field)
	payloadSize := proto.MaxFrameSize - 4 - 2 - 2 - 4
	msg := make([]byte, payloadSize)
	for i := range msg {
		msg[i] = byte(i % 256)
	}

	done := make(chan error)
	go func() {
		done <- proto.WriteFrame(w, [][]byte{msg})
	}()

	// read frameLen
	var frameLen uint32
	if err := binary.Read(r, binary.BigEndian, &frameLen); err != nil {
		t.Fatalf("read frameLen failed: %v", err)
	}

	// total bytes in frame should match exactly
	if uint64(frameLen)+4 != proto.MaxFrameSize {
		t.Fatalf("expected frameLen+4=%d, got %d", proto.MaxFrameSize, frameLen+4)
	}

	// read the rest of the frame
	body := make([]byte, frameLen)
	if _, err := io.ReadFull(r, body); err != nil {
		t.Fatalf("read frame body failed: %v", err)
	}

	// recompute CRC
	crcOffset := len(body) - 4
	payload := body[:crcOffset]
	crcGot := binary.BigEndian.Uint32(body[crcOffset:])

	crc := crc32.NewIEEE()
	crc.Write(body[0:4]) // flags + msgCount
	crc.Write(payload[4:]) // messages
	if crcGot != crc.Sum32() {
		t.Fatalf("CRC mismatch: got %08x, want %08x", crcGot, crc.Sum32())
	}

	// finish write goroutine
	if err := <-done; err != nil {
		t.Fatalf("WriteFrame error: %v", err)
	}
}

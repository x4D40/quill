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
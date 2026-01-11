package main

import (
	"encoding/binary"
	"hash/crc32"
	"net"
)

func main() {

}

func WriteFrame(conn net.Conn, messages [][]byte) error {
	if len(messages) == 0 {
		return nil
	}

	// Calculate payload size (messages only)
	var messagesLen int
	for _, m := range messages {
		messagesLen += len(m)
	}

	// Frame layout:
	// [frameLen u32]
	// [flags u16][msgCount u16]
	// [messages...]
	// [crc32 u32]

	const frameHeaderLen = 4 + 2 + 2
	const frameTrailerLen = 4

	frameLen := uint32(frameHeaderLen - 4 + messagesLen + frameTrailerLen)
	// note: frameLen excludes itself

	// ---- Build small fixed buffers (stack or pooled) ----

	var hdr [8]byte // frameLen + flags + msgCount
	binary.BigEndian.PutUint32(hdr[0:4], frameLen)
	binary.BigEndian.PutUint16(hdr[4:6], 0) // flags
	binary.BigEndian.PutUint16(hdr[6:8], uint16(len(messages)))

	var crcBuf [4]byte // crc32 trailer

	// ---- Build iovec ----

	// +2 = header + crc
	iov := make(net.Buffers, 0, len(messages)+2)
	iov = append(iov, hdr[:])

	for _, m := range messages {
		iov = append(iov, m)
	}

	// ---- Compute CRC without copying ----
	crc := crc32.NewIEEE()

	// CRC covers everything except frameLen
	crc.Write(hdr[4:]) // flags + msgCount
	for _, m := range messages {
		crc.Write(m)
	}

	binary.BigEndian.PutUint32(crcBuf[:], crc.Sum32())
	iov = append(iov, crcBuf[:])

	// ---- Single syscall (writev) ----
	_, err := iov.WriteTo(conn)
	return err
}

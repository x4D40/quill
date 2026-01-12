package proto

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"math"
	"net"
)

// ---- Errors ----
var (
	ErrTooManyMessages = errors.New("too many messages in frame")
	ErrFrameTooLarge   = errors.New("frame too large")
)

const (
	MaxMessagesPerFrame = math.MaxUint16
	MaxFrameSize        = 1 * 1024 * 1024 // 1 MB per frame
)

// WriteFrame writes a frame containing the given messages to the connection.
// Frame layout:
// [frameLen u32] (not included in frameLen)
// [flags u16]
// [msgCount u16]
// [messages...]
// [crc32 u32]
func WriteFrame(conn io.Writer, messages [][]byte) error {
	if len(messages) == 0 {
		return nil
	}
	if len(messages) > MaxMessagesPerFrame {
		return ErrTooManyMessages
	}

	// calculate total messages length
	var messagesLen int
	for _, m := range messages {
		messagesLen += len(m)
	}

	const frameHeaderLen = 4 + 2 + 2 // frameLen u32 + flags u16 + msgCount u16
	const frameTrailerLen = 4        // crc32

	if uint64(messagesLen)+frameHeaderLen-4+frameTrailerLen > MaxFrameSize-4 {
    return ErrFrameTooLarge
	}

	frameLen := uint32(frameHeaderLen-4 + messagesLen + frameTrailerLen) // excludes frameLen itself

	// ---- build small fixed buffers ----
	var hdr [8]byte // frameLen + flags + msgCount
	binary.BigEndian.PutUint32(hdr[0:4], frameLen)
	binary.BigEndian.PutUint16(hdr[4:6], 0)                 // flags
	binary.BigEndian.PutUint16(hdr[6:8], uint16(len(messages))) // msg count

	var crcBuf [4]byte

	// ---- build iovec ----
	iov := make(net.Buffers, 0, len(messages)+2)
	iov = append(iov, hdr[:])

	// ---- compute CRC without copying ----
	crc := crc32.NewIEEE()
	crc.Write(hdr[4:]) // flags + msgCount

	for _, m := range messages {
		iov = append(iov, m)
		crc.Write(m)
	}

	binary.BigEndian.PutUint32(crcBuf[:], crc.Sum32())
	iov = append(iov, crcBuf[:])

	// ---- write loop to handle partial writes ----
	return writeAll(conn, iov)
}

// writeAll writes all buffers in iov to conn, handling partial writes.
func writeAll(conn io.Writer, bufs net.Buffers) error {

	for len(bufs) > 0 {
		n, err := bufs.WriteTo(conn)
		if err != nil {
			return err
		}

		// advance through fully written buffers
		var i int
		for i = 0; i < len(bufs) && n >= int64(len(bufs[i])); i++ {
			n -= int64(len(bufs[i]))
		}
		bufs = bufs[i:]

		// if n > 0, the first buffer was partially written
		if n > 0 && len(bufs) > 0 {
			bufs[0] = bufs[0][n:]
		}
	}
	return nil
}


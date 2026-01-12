## Overview

The `proto` package defines the wire protocol for broker-client communication, including message serialization, deserialization, and framing. It supports efficient, zero-copy payload handling and is designed to enforce per-message and per-frame size limits.

---

## Message Envelope

All messages share a common envelope:

```
[op u8]         // Operation type
[msgLen u32]    // Length of payload + header fields after msgLen
[txnID u32]     // Transaction ID
[payload...]    // Operation-specific payload
```

### Supported Operations (`Op`)

| Op  | Description                                       |
| --- | ------------------------------------------------- |
| 0   | `Ok` – acknowledgement message                    |
| 1   | `Publish` – send messages to topics               |
| 2   | `Notify` – notify subscribers of new messages     |
| 3   | `Subscribe` – request a subscription              |
| 4   | `Fetch` – request new messages for a subscription |
| 5   | `Ack` – acknowledge consumption of messages       |

---

## PublishMessage Format

`PublishMessage` contains one or more records in a single message.

```
PublishMessage :=
  txnID        u32
  recordCount  u16
  repeated recordCount times:
    topicLen   u16
    topic      []byte
    payloadLen u32
    payload    []byte
    crc32      u32  // CRC32 of topicLen+topic+payloadLen+payload
```

### Notes

- `txnID` identifies the logical transaction.
- `recordCount` is the number of records in the message.
- Payload is zero-copy into the message buffer for efficiency.
- **Max message size**: 512 KB (`maxMessageSize`).

---

## OkMessage Format

`OkMessage` acknowledges a transaction:

```
OkMessage :=
  txnID u32
```

- No payload.
- Max size is implicit from envelope: 1 + 4 + 4 = 9 bytes.

---

## Frame Format

Frames group multiple messages for network transport and backpressure control.

```
Frame :=
  frameLen u32   // Excludes this field itself
  flags    u16
  msgCount u16
  repeated msgCount times:
    Message...
  crc32    u32 // CRC32 of flags+msgCount+messages
```

### Constraints

- **Max frame size**: 1 MB (`MaxFrameSize`) including `frameLen` field.
- **Max messages per frame**: 65535 (`MaxMessagesPerFrame`).
- CRC32 ensures integrity of flags, message count, and payload.

---

## NotifyMessage Concept

The broker uses `Notify` to inform subscribers of new records:

```
Notify :=
  subscriptionID u32
  recordCount    u16
  repeated recordCount times:
    recordID      u64  // high bits = segment number, low bits = file offset
    recordLen     u32
    recordPayload []byte
```

- Payload points **directly into the broker’s immutable segments** (zero-copy).
- `recordID` is derived from segment and offset, allowing consumers to fetch efficiently.

---

## Backpressure Model

- Consumer specifies how much data it can accept per subscription via `FETCH`.
- Broker tracks **ingress buffer** and fan-out per subscription.
- `Ack` moves the **low watermark** (persisted to RocksDB or similar).
- `Fetch` moves the **high watermark** (non-persistent, controls frame scheduling).

---

## Size Limits

| Limit              | Value  |
| ------------------ | ------ |
| Max message size   | 512 KB |
| Max frame size     | 1 MB   |
| Max messages/frame | 65535  |
| Segment file size  | 1 GB   |

- Individual record sizes should be capped reasonably (TBD), independent of frame or segment sizes.

---

## Usage Examples

### Writing a PublishMessage

```go
payload := []byte{'h', 'e', 'l', 'l', 'o'}
pub := proto.NewPublishMessage(42, 1, payload)

buf := make([]byte, 1024)
n, err := pub.Write(buf)
if err != nil {
    log.Fatal(err)
}

// buf[:n] now contains the serialized message
```

### Reading a Message

```go
var msg proto.Message
if err := msg.Unmarshal(buf[:n]); err != nil {
    log.Fatal(err)
}

switch msg.Op {
case proto.OpPublish:
    var pub proto.PublishMessage
    pub.Unmarshal(&msg)
    fmt.Printf("Received %d records\n", pub.RecordCount())
}
```

### Writing a Frame

```go
msgs := [][]byte{buf[:n], buf[:n]} // two serialized messages
err := proto.WriteFrame(conn, msgs)
```

---

## Notes for Developers

- Use **zero-copy slices** where possible to reduce memory overhead.
- `PublishMessage` and `OkMessage` can be stack-allocated in performance-sensitive paths.
- Do **not** rely on frame splitting; currently frames are capped at `MaxFrameSize`.
- All numeric fields use **big-endian** encoding.
- Record offsets and IDs are immutable once written to segments.

package storage

type RecordID uint64

func MakeRecordID(segment uint32, offset uint32) RecordID {
	return RecordID(uint64(segment)<<32 | uint64(offset))
}

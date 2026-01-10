package storage

import (
	"fmt"
	"os"
	"path/filepath"
)

type Segment struct {
	id     uint32
	file   *os.File
	offset uint32
	bytes  int64
}

func OpenSegment(dir string, id uint32) (*Segment, error) {
	path := filepath.Join(dir, fmt.Sprintf("%06d.log", id))
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0644)
	if err != nil {
		return nil, err
	}

	info, err := f.Stat()
	if err != nil {
		return nil, err
	}

	return &Segment{
		id:     id,
		file:   f,
		offset: uint32(info.Size()),
		bytes:  info.Size(),
	}, nil
}
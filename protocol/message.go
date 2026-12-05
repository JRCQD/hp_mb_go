package protocol

import (
	"encoding/binary"
	"io"
	"time"
)

type Message struct {
	Topic   []byte
	Message []byte

	// EnqueuedAt is internal delivery metadata and is not encoded on the wire.
	EnqueuedAt time.Time
}

func (m *Message) Encode(dst []byte) (int, error) {
	if m == nil {
		return 0, ErrNilWireMessage
	}

	if len(m.Topic) > MaxTopicSize {
		return 0, ErrTopicTooLarge
	}
	if len(m.Message) > MaxPayloadSize {
		return 0, ErrPayloadTooLarge
	}

	size := m.EncodedSize()
	if len(dst) < size {
		return 0, io.ErrShortBuffer
	}

	dst[0] = byte(BroadcastMessage)
	dst[1] = byte(len(m.Topic))
	binary.BigEndian.PutUint32(dst[2:HeaderSize], uint32(len(m.Message)))
	copy(dst[HeaderSize:], m.Topic)
	copy(dst[HeaderSize+len(m.Topic):size], m.Message)

	return size, nil
}

func (m *Message) EncodedSize() int {
	if m == nil {
		return 0
	}

	return HeaderSize + len(m.Topic) + len(m.Message)
}

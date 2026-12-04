package protocol

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

type ProtocolType uint8

// [ProtocolType: uint8, TopicLength: uint8, PayloadLength: uint32, TopicName []byte, Message []byte]
const (
	BroadcastMessage ProtocolType = iota
	CreateTopic
	DeleteTopic
	Subscribe
	Unsubscribe
)

const (
	HeaderSize     = 6
	MaxTopicSize   = 255
	MaxPayloadSize = 1 << 20
)

var ErrInvalidProtocolType = errors.New("invalid protocol type")

var (
	ErrNilWireMessage  = errors.New("nil wire message")
	ErrTopicTooLarge   = errors.New("topic exceeds maximum size")
	ErrPayloadTooLarge = errors.New("payload exceeds maximum size")
)

type WireMessage struct {
	Type    ProtocolType
	Topic   []byte
	Payload []byte
}

func (m *WireMessage) EncodedSize() int {
	if m == nil {
		return 0
	}

	return HeaderSize + len(m.Topic) + len(m.Payload)
}

func (m *WireMessage) Encode(dst []byte) (int, error) {
	if m == nil {
		return 0, ErrNilWireMessage
	}
	if m.Type > Unsubscribe {
		return 0, fmt.Errorf("%w: %d", ErrInvalidProtocolType, m.Type)
	}
	if len(m.Topic) > MaxTopicSize {
		return 0, ErrTopicTooLarge
	}
	if len(m.Payload) > MaxPayloadSize {
		return 0, ErrPayloadTooLarge
	}

	size := m.EncodedSize()
	if len(dst) < size {
		return 0, io.ErrShortBuffer
	}

	dst[0] = byte(m.Type)
	dst[1] = byte(len(m.Topic))
	binary.BigEndian.PutUint32(dst[2:HeaderSize], uint32(len(m.Payload)))
	copy(dst[HeaderSize:], m.Topic)
	copy(dst[HeaderSize+len(m.Topic):size], m.Payload)

	return size, nil
}

func Decode(src []byte) (WireMessage, int, error) {
	if len(src) < HeaderSize {
		return WireMessage{}, 0, io.ErrUnexpectedEOF
	}

	header := src[:HeaderSize]
	protocolType := ProtocolType(header[0])
	if protocolType > Unsubscribe {
		return WireMessage{}, 0, fmt.Errorf("%w: %d", ErrInvalidProtocolType, protocolType)
	}
	topicLength := int(header[1])
	topicEnd := HeaderSize + topicLength
	msgLength := int(binary.BigEndian.Uint32(header[2:HeaderSize]))
	if msgLength > MaxPayloadSize {
		return WireMessage{}, 0, ErrPayloadTooLarge
	}
	payloadEnd := topicEnd + msgLength
	if len(src) < payloadEnd {
		return WireMessage{}, 0, io.ErrUnexpectedEOF
	}

	wireMessage := WireMessage{
		Type:    protocolType,
		Topic:   src[HeaderSize:topicEnd:topicEnd],
		Payload: src[topicEnd:payloadEnd:payloadEnd],
	}
	return wireMessage, payloadEnd, nil
}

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

type WireMessage struct {
	Type    ProtocolType
	Topic   []byte
	Payload []byte
}

func (m *WireMessage) EncodedSize() int {
	return 0
}

func (m * WireMessage) Encode(dst []byte) (int, error) {
	return 0, nil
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

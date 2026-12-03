package main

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

type WireMessage struct {
	Type    ProtocolType
	Topic   []byte
	Payload []byte
}

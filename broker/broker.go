package broker

import (
	"context"
	"hp_go/protocol"
	"hp_go/subscriber"
)

type Broker struct {
	topics TopicRegistry
	ctx    context.Context
}

func (b *Broker) Dispatch(wm protocol.WireMessage, sub *subscriber.Subscriber) error {
	switch wm.Type {
	case protocol.BroadcastMessage:
		return b.Broadcast(protocol.Message{Topic: wm.Topic, Message: wm.Payload})
	case protocol.CreateTopic:
		return b.CreateTopic(wm.Topic)
	case protocol.DeleteTopic:
		return b.DeleteTopic(wm.Topic)
	case protocol.Subscribe:
		return b.Subscribe(wm.Topic, sub)
	}

	return protocol.ErrInvalidProtocolType
}

func (b *Broker) Broadcast(msg protocol.Message) error {
	return b.topics.Broadcast(msg.Topic, msg.Message)
}

func (b *Broker) CreateTopic(topic []byte) error {
	return nil
}

func (b *Broker) DeleteTopic(topic []byte) error {
	return nil
}

func (b *Broker) Subscribe(topic []byte, sub *subscriber.Subscriber) error {
	return b.topics.Subscribe(topic, sub)
}

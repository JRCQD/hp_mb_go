package broker

import (
	"context"
	"hp_go/protocol"
	"hp_go/subscriber"
	"time"
)

type Broker struct {
	topics *TopicRegistry
	ctx    context.Context
}

func NewBroker(ctx context.Context, topics *TopicRegistry) Broker {
	return Broker{topics, ctx}
}

func (b *Broker) Dispatch(wm protocol.WireMessage, sub *subscriber.Subscriber) error {
	switch wm.Type {
	case protocol.BroadcastMessage:
		return b.Broadcast(protocol.Message{
			Topic:      wm.Topic,
			Message:    wm.Payload,
			EnqueuedAt: time.Now(),
		})
	case protocol.CreateTopic:
		return b.CreateTopic(wm.Topic)
	case protocol.DeleteTopic:
		b.DeleteTopic(wm.Topic)
		return nil
	case protocol.Subscribe:
		_, err := b.Subscribe(wm.Topic, sub)
		return err
	case protocol.Unsubscribe:
		return b.Unsubscribe(wm.Topic, sub)
	}

	return protocol.ErrInvalidProtocolType
}

func (b *Broker) Broadcast(msg protocol.Message) error {
	return b.topics.BroadcastMessage(msg)
}

func (b *Broker) CreateTopic(topic []byte) error {
	_, err := b.topics.Create(topic)
	return err
}

func (b *Broker) DeleteTopic(topic []byte) {
	b.topics.Delete(topic)
}

func (b *Broker) Subscribe(topic []byte, sub *subscriber.Subscriber) (*Topic, error) {
	t, err := b.topics.Subscribe(topic, sub)
	return t, err
}

func (b *Broker) Unsubscribe(topic []byte, sub *subscriber.Subscriber) error {
	return b.topics.Unsubscribe(topic, sub)
}

package broker

import "hp_go/protocol"

type Broker struct{}



func (b *Broker) Dispatch(wm protocol.WireMessage) error {
	switch wm.Type{
	case protocol.BroadcastMessage:
		return b.Broadcast(protocol.Message{Topic: string(wm.Topic), Message: wm.Payload})
	case protocol.CreateTopic:
		return b.CreateTopic(wm.Topic)
	case protocol.DeleteTopic:
		return b.DeleteTopic(wm.Topic)
	// Subscribe an unsubscribe are not implemented at the moment
	}

	return protocol.ErrInvalidProtocolType
}

func (b *Broker) Broadcast(msg protocol.Message) error {
	return nil
}

func (b *Broker) CreateTopic(topic []byte) error {
	return nil
}

func (b *Broker) DeleteTopic(topic []byte) error {
	return nil
}
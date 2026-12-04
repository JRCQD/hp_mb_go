package bus

import (
	"hp_go/protocol"
	"hp_go/subscriber"
)

type Bus interface {
	Publish(msg protocol.Message) error
	Subscribe(topic string) *subscriber.Subscriber
	Unsubscribe(sub *subscriber.Subscriber)
}

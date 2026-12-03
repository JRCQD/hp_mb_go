package bus
import (
	"hp_go/protocol"
	"hp_go/subscriber"
)

type Bus interface {
	Publish(msg protocol.Message) error
	Subscribe(topic string) *subscriber.Subscription
	Unsubscribe(sub *subscriber.Subscription)
}
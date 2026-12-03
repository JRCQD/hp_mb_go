package protocol
import "hp_go/subscriber"
type Message struct {
	Topic   string
	Message []byte
}

type Bus interface {
	Publish(msg Message) error
	Subscribe(topic string) *subscriber.Subscription
	Unsubscribe(sub *subscriber.Subscription)
}

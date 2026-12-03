package protocol

type Message struct {
	Topic   string
	Message []byte
}

type Bus interface {
	Publish(msg Message) error
	Subscribe(topic string) *Subscription
	Unsubscribe(sub *Subscription)
}

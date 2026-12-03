package subscriber

import "hp_go/protocol"

type SubscriberID uint64

type Subscriber struct {
	ID SubscriberID
	Queue chan protocol.Message
}
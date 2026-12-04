package subscriber

import (
	"context"
	"hp_go/protocol"
)

type Subscriber struct {
	Queue chan protocol.Message
}

func NewSubscriber(capacity int) *Subscriber {
	return &Subscriber{Queue: make(chan protocol.Message, capacity)}
}

func (s *Subscriber) Listen(ctx context.Context) {
	for {
		select {
		case msg := <-s.Queue:
			s.dispatchMessage(&msg)
		case <-ctx.Done():
			return
		}
	}
}

func (s *Subscriber) dispatchMessage(msg *protocol.Message) {

}

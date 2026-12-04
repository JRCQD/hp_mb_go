package subscriber

import (
	"context"
	"hp_go/protocol"
	"net"
)

type Subscriber struct {
	Queue chan protocol.Message
	conn net.Conn
}

func NewSubscriber(capacity int, conn net.Conn) *Subscriber {
	return &Subscriber{Queue: make(chan protocol.Message, capacity), conn: conn}
}

func (s *Subscriber) Listen(ctx context.Context) {
	for {
		select {
		case msg, ok := <-s.Queue:
			if !ok {
				return
			}
			s.dispatchMessage(&msg)
		case <-ctx.Done():
			return
		}
	}
}

func (s *Subscriber) dispatchMessage(msg *protocol.Message) {

}

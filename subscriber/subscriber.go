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
	buffer := make([]byte, 4096)

	for {
		select {
		case msg, ok := <-s.Queue:
			if !ok {
				return
			}
			s.dispatchMessage(&msg, buffer)
		case <-ctx.Done():
			return
		}
	}
}

func (s *Subscriber) dispatchMessage(msg *protocol.Message, buffer []byte) error {

	size := msg.EncodedSize()
	if cap(buffer) < size {
		buffer = make([]byte, max(size, cap(buffer)*2))
	}


	n, err := msg.Encode(buffer[:size])
	if err != nil {
		return err
	}

	if _, err := s.conn.Write(buffer[:n]); err != nil {
		return err
	}
	return nil
}

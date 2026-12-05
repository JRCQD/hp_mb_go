package subscriber

import (
	"context"
	"errors"
	"hp_go/protocol"
	"net"
)

type Subscriber struct {
	Queue            chan protocol.Message
	conn             net.Conn
	deliveryObserver func(protocol.Message)
}

func NewSubscriber(capacity int, conn net.Conn) *Subscriber {
	return &Subscriber{Queue: make(chan protocol.Message, capacity), conn: conn}
}

func (s *Subscriber) SetDeliveryObserver(observer func(protocol.Message)) {
	s.deliveryObserver = observer
}

func (s *Subscriber) Listen(ctx context.Context) error {
	buffer := make([]byte, 4096)

	for {
		select {
		case msg, ok := <-s.Queue:
			if !ok {
				return errors.New("error receiving message")
			}
			if err := s.dispatchMessage(&msg, buffer); err != nil {
				return err
			}
			if s.deliveryObserver != nil {
				s.deliveryObserver(msg)
			}
		case <-ctx.Done():
			return nil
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

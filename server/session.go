package bus

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"hp_go/broker"
	"hp_go/protocol"
	"hp_go/subscriber"
	"io"
	"net"
)

type Session struct {
	conn          net.Conn
	broker        *broker.Broker
	metrics       *Metrics
	subscriber    *subscriber.Subscriber
	subscriptions map[string]*broker.Topic
}

func NewSession(conn net.Conn, b *broker.Broker) *Session {
	return newSession(conn, b, nil)
}

func newSession(conn net.Conn, b *broker.Broker, metrics *Metrics) *Session {
	return &Session{
		conn:          conn,
		broker:        b,
		metrics:       metrics,
		subscriptions: make(map[string]*broker.Topic),
	}
}

func (s *Session) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	s.subscriber = subscriber.NewSubscriber(128, s.conn)
	if s.metrics != nil {
		s.subscriber.SetDeliveryObserver(s.metrics.recordDelivered)
	}

	stop := context.AfterFunc(ctx, func() {
		s.conn.Close()
	})
	defer stop()
	writerDone := make(chan error, 1)

	go func() {
		err := s.subscriber.Listen(ctx)
		cancel()
		writerDone <- err
	}()

	readErr := s.readLoop()

	cancel()
	s.conn.Close()

	writerErr := <-writerDone
	s.cleanup()

	if writerErr != nil &&
		!errors.Is(writerErr, context.Canceled) &&
		!errors.Is(writerErr, net.ErrClosed) {
		return writerErr
	}

	return readErr
}

func (s *Session) readLoop() error {
	reader := bufio.NewReaderSize(s.conn, 64*1024)

	var header [protocol.HeaderSize]byte

	for {
		if _, err := io.ReadFull(reader, header[:]); err != nil {
			return err
		}

		topicLength := int(header[1])
		payloadLength := binary.BigEndian.Uint32(header[2:6])

		if payloadLength > protocol.MaxPayloadSize {
			return protocol.ErrPayloadTooLarge
		}

		size := protocol.HeaderSize +
			topicLength + int(payloadLength)

		buffer := make([]byte, size)
		copy(buffer, header[:])

		if _, err := io.ReadFull(
			reader, buffer[protocol.HeaderSize:],
		); err != nil {
			return err
		}

		wm, _, err := protocol.Decode(buffer)
		if err != nil {
			return err
		}

		if err := s.dispatch(wm); err != nil {
			return err
		}
	}
}

func (s *Session) cleanup() {
	for _, topic := range s.subscriptions {
		topic.Unsubscribe(s.subscriber)
	}
	clear(s.subscriptions)
}

func (s *Session) dispatch(wm protocol.WireMessage) error {
	switch wm.Type {
	case protocol.Subscribe:
		topic, err := s.broker.Subscribe(
			wm.Topic, s.subscriber,
		)
		if err != nil {
			return err
		}

		s.subscriptions[topic.Name] = topic
		return nil

	case protocol.Unsubscribe:
		name := string(wm.Topic)

		if topic, exists := s.subscriptions[name]; exists {
			topic.Unsubscribe(s.subscriber)
			delete(s.subscriptions, name)
		}

		return nil

	default:
		err := s.broker.Dispatch(wm, s.subscriber)
		if err == nil && s.metrics != nil && wm.Type == protocol.BroadcastMessage {
			s.metrics.recordPublished(len(wm.Payload))
		}
		return err
	}
}

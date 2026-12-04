package broker

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"hp_go/protocol"
)

func TestBrokerDispatchCommands(t *testing.T) {
	for _, connection := range testSubscriberConnections(t) {
		t.Run(connection.name, func(t *testing.T) {
			registry := newTestTopicRegistry()
			broker := NewBroker(context.Background(), registry)
			topic := []byte("events")
			sub := newTestSubscriber(1, connection.conn)

			if err := broker.Dispatch(protocol.WireMessage{Type: protocol.CreateTopic, Topic: topic}, nil); err != nil {
				t.Fatalf("Dispatch(CreateTopic) error = %v", err)
			}

			if err := broker.Dispatch(protocol.WireMessage{Type: protocol.Subscribe, Topic: topic}, sub); err != nil {
				t.Fatalf("Dispatch(Subscribe) error = %v", err)
			}

			payload := []byte("hello")
			if err := broker.Dispatch(protocol.WireMessage{
				Type:    protocol.BroadcastMessage,
				Topic:   topic,
				Payload: payload,
			}, nil); err != nil {
				t.Fatalf("Dispatch(BroadcastMessage) error = %v", err)
			}

			select {
			case got := <-sub.Queue:
				if !bytes.Equal(got.Topic, topic) || !bytes.Equal(got.Message, payload) {
					t.Fatalf("broadcast = %#v, want topic %q and payload %q", got, topic, payload)
				}
			default:
				t.Fatal("subscriber did not receive broadcast")
			}

			if err := broker.Dispatch(protocol.WireMessage{Type: protocol.DeleteTopic, Topic: topic}, nil); err != nil {
				t.Fatalf("Dispatch(DeleteTopic) error = %v", err)
			}
			if _, ok := registry.Get(topic); ok {
				t.Fatal("topic still exists after Dispatch(DeleteTopic)")
			}
		})
	}
}

func TestBrokerDispatchInvalidType(t *testing.T) {
	registry := newTestTopicRegistry()
	broker := NewBroker(context.Background(), registry)

	err := broker.Dispatch(protocol.WireMessage{Type: protocol.ProtocolType(255)}, nil)
	if !errors.Is(err, protocol.ErrInvalidProtocolType) {
		t.Fatalf("Dispatch() error = %v, want %v", err, protocol.ErrInvalidProtocolType)
	}
}

func TestBrokerDispatchPropagatesTopicErrors(t *testing.T) {
	registry := newTestTopicRegistry()
	broker := NewBroker(context.Background(), registry)
	missing := []byte("missing")
	sub := newTestSubscriber(1, nil)

	for _, command := range []protocol.ProtocolType{
		protocol.BroadcastMessage,
		protocol.Subscribe,
		protocol.Unsubscribe,
	} {
		err := broker.Dispatch(protocol.WireMessage{Type: command, Topic: missing}, sub)
		if !errors.Is(err, ErrNoSuchTopic) {
			t.Errorf("Dispatch(%v) error = %v, want %v", command, err, ErrNoSuchTopic)
		}
	}
}

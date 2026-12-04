package broker

import (
	"context"
	"strconv"
	"testing"

	"hp_go/protocol"
	"hp_go/subscriber"
)

func TestTopicRegistryUnsubscribe(t *testing.T) {
	registry := newTestTopicRegistry()
	topic := []byte("events")
	if _, err := registry.Create(topic); err != nil {
		t.Fatal(err)
	}

	keep := newTestSubscriber(1, nil)
	remove := newTestSubscriber(1, nil)
	if _, err := registry.Subscribe(topic, keep); err != nil {
		t.Fatal(err)
	}
	if _, err := registry.Subscribe(topic, remove); err != nil {
		t.Fatal(err)
	}

	if err := registry.Unsubscribe(topic, remove); err != nil {
		t.Fatalf("Unsubscribe() error = %v", err)
	}
	if err := registry.Broadcast(topic, []byte("hello")); err != nil {
		t.Fatal(err)
	}

	if got := <-keep.Queue; string(got.Message) != "hello" {
		t.Errorf("remaining subscriber received %q, want %q", got.Message, "hello")
	}
	select {
	case got := <-remove.Queue:
		t.Errorf("unsubscribed subscriber received %#v", got)
	default:
	}

	// Unsubscribe is idempotent for an existing topic.
	if err := registry.Unsubscribe(topic, remove); err != nil {
		t.Errorf("second Unsubscribe() error = %v", err)
	}
}

func TestTopicRegistryUnsubscribeRemovesOnlyTarget(t *testing.T) {
	registry := newTestTopicRegistry()
	topic := []byte("events")
	if _, err := registry.Create(topic); err != nil {
		t.Fatal(err)
	}

	subscribers := make([]*subscriber.Subscriber, 5)
	for index := range subscribers {
		subscribers[index] = newTestSubscriber(1, nil)
		if _, err := registry.Subscribe(topic, subscribers[index]); err != nil {
			t.Fatalf("Subscribe(%d) error = %v", index, err)
		}
	}

	target := subscribers[2]
	if err := registry.Unsubscribe(topic, target); err != nil {
		t.Fatalf("Unsubscribe() error = %v", err)
	}
	if err := registry.Broadcast(topic, []byte("hello")); err != nil {
		t.Fatalf("Broadcast() error = %v", err)
	}

	for index, sub := range subscribers {
		select {
		case got := <-sub.Queue:
			if sub == target {
				t.Errorf("target subscriber %d received %#v", index, got)
			} else if string(got.Message) != "hello" {
				t.Errorf("subscriber %d received %q, want %q", index, got.Message, "hello")
			}
		default:
			if sub != target {
				t.Errorf("subscriber %d did not receive the broadcast", index)
			}
		}
	}
}

func TestBrokerDispatchUnsubscribe(t *testing.T) {
	registry := newTestTopicRegistry()
	topic := []byte("events")
	if _, err := registry.Create(topic); err != nil {
		t.Fatal(err)
	}

	sub := newTestSubscriber(1, nil)
	broker := NewBroker(context.TODO(), registry)
	if err := broker.Dispatch(protocol.WireMessage{Type: protocol.Subscribe, Topic: topic}, sub); err != nil {
		t.Fatal(err)
	}
	if err := broker.Dispatch(protocol.WireMessage{Type: protocol.Unsubscribe, Topic: topic}, sub); err != nil {
		t.Fatalf("Dispatch(Unsubscribe) error = %v", err)
	}
	if err := broker.Broadcast(protocol.Message{Topic: topic, Message: []byte("hello")}); err != nil {
		t.Fatal(err)
	}

	select {
	case got := <-sub.Queue:
		t.Errorf("unsubscribed subscriber received %#v", got)
	default:
	}
}

func TestTopicRegistryUnsubscribeMissingTopic(t *testing.T) {
	registry := newTestTopicRegistry()
	err := registry.Unsubscribe([]byte("missing"), newTestSubscriber(1, nil))
	if err != ErrNoSuchTopic {
		t.Fatalf("Unsubscribe() error = %v, want %v", err, ErrNoSuchTopic)
	}
}

// go test -run '^$' -bench='^BenchmarkUnsubscribe$' -benchtime=10000x ./broker
func BenchmarkUnsubscribe(b *testing.B) {
	for _, subscriberCount := range []int{10, 100, 1000, 10_000} {
		b.Run(strconv.Itoa(subscriberCount), func(b *testing.B) {
			benchmarkUnsubscribe(b, subscriberCount)
		})
	}
}

func benchmarkUnsubscribe(b *testing.B, subscriberCount int) {
	topicName := []byte("events")
	registry := newTestTopicRegistry()
	topic, err := registry.Create(topicName)
	if err != nil {
		b.Fatal(err)
	}

	subscribers := make([]*subscriber.Subscriber, subscriberCount)
	for index := range subscribers {
		subscribers[index] = newTestSubscriber(1, nil)
		if _, err := registry.Subscribe(topicName, subscribers[index]); err != nil {
			b.Fatalf("Subscribe(%d) error = %v", index, err)
		}
	}
	target := subscribers[subscriberCount/2]

	b.ReportAllocs()
	b.ResetTimer()

	for b.Loop() {
		b.StopTimer()
		topic.subscribers[target] = struct{}{}
		b.StartTimer()

		if err := registry.Unsubscribe(topicName, target); err != nil {
			b.Fatal(err)
		}
	}
}

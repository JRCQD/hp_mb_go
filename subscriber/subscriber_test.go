package subscriber

import (
	"context"
	"testing"
	"time"

	"hp_go/protocol"
)

func TestNewSubscriberQueueCapacity(t *testing.T) {
	sub := NewSubscriber(3, nil)
	if got := cap(sub.Queue); got != 3 {
		t.Fatalf("queue capacity = %d, want 3", got)
	}
}

func TestListenStopsOnContextCancellation(t *testing.T) {
	sub := NewSubscriber(1, nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		sub.Listen(ctx)
		close(done)
	}()
	cancel()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Listen() did not stop after context cancellation")
	}
}

func TestListenStopsWhenQueueCloses(t *testing.T) {
	sub := NewSubscriber(1, nil)
	done := make(chan struct{})

	go func() {
		sub.Listen(context.Background())
		close(done)
	}()
	close(sub.Queue)

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Listen() did not stop after queue closure")
	}
}

func TestListenConsumesQueuedMessages(t *testing.T) {
	sub := NewSubscriber(1, nil)
	sub.Queue <- protocol.Message{Topic: []byte("events"), Message: []byte("hello")}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		sub.Listen(ctx)
		close(done)
	}()

	deadline := time.After(time.Second)
	for len(sub.Queue) != 0 {
		select {
		case <-deadline:
			cancel()
			<-done
			t.Fatal("Listen() did not consume queued message")
		default:
			time.Sleep(time.Millisecond)
		}
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Listen() did not stop after cancellation")
	}
}


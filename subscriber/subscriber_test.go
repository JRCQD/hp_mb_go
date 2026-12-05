package subscriber

import (
	"bytes"
	"context"
	"io"
	"net"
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
	client, server := net.Pipe()
	readerDone := make(chan struct{})
	go func() {
		_, _ = io.Copy(io.Discard, server)
		close(readerDone)
	}()
	defer func() {
		_ = client.Close()
		_ = server.Close()
		<-readerDone
	}()

	sub := NewSubscriber(1, client)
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

func TestListenWritesMessageToSocket(t *testing.T) {
	client, server := net.Pipe()
	t.Cleanup(func() {
		_ = client.Close()
		_ = server.Close()
	})

	sub := NewSubscriber(1, client)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		sub.Listen(ctx)
		close(done)
	}()

	want := protocol.Message{
		Topic:   []byte("events"),
		Message: []byte("hello"),
	}
	sub.Queue <- want

	frame := make([]byte, want.EncodedSize())
	if _, err := io.ReadFull(server, frame); err != nil {
		t.Fatalf("ReadFull() error = %v", err)
	}
	expected := []byte{
		byte(protocol.BroadcastMessage), 6,
		0, 0, 0, 5,
		'e', 'v', 'e', 'n', 't', 's',
		'h', 'e', 'l', 'l', 'o',
	}
	if !bytes.Equal(frame, expected) {
		t.Fatalf("socket bytes = %x, want %x", frame, expected)
	}

	got, consumed, err := protocol.Decode(frame)
	if err != nil {
		t.Fatalf("Decode() error = %v", err)
	}
	if consumed != len(frame) {
		t.Fatalf("Decode() consumed = %d, want %d", consumed, len(frame))
	}
	if got.Type != protocol.BroadcastMessage || string(got.Topic) != string(want.Topic) || string(got.Payload) != string(want.Message) {
		t.Fatalf("socket message = %#v, want broadcast %q/%q", got, want.Topic, want.Message)
	}

	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Listen() did not stop after cancellation")
	}
}

func TestListenReturnsWriteError(t *testing.T) {
	client, server := net.Pipe()
	if err := server.Close(); err != nil {
		t.Fatal(err)
	}

	sub := NewSubscriber(1, client)
	sub.Queue <- protocol.Message{Topic: []byte("events"), Message: []byte("hello")}

	err := sub.Listen(context.Background())
	if err == nil {
		t.Fatal("Listen() error = nil, want socket write error")
	}
}

package bus

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"hp_go/broker"
	"hp_go/protocol"
)

func TestServerServeAcceptsTCPSession(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	registry := broker.NewRegistry()
	if _, err := registry.Create([]byte("events")); err != nil {
		t.Fatal(err)
	}
	b := broker.NewBroker(context.Background(), registry)
	server := NewServer(&b)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve(ctx, listener) }()

	client, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	writeSessionMessage(t, client, protocol.WireMessage{
		Type:  protocol.Subscribe,
		Topic: []byte("events"),
	})
	writeSessionMessage(t, client, protocol.WireMessage{
		Type:    protocol.BroadcastMessage,
		Topic:   []byte("events"),
		Payload: []byte("hello"),
	})

	got := readSessionMessage(t, client)
	if got.Type != protocol.BroadcastMessage || string(got.Topic) != "events" || string(got.Payload) != "hello" {
		t.Fatalf("received %#v, want broadcast events/hello", got)
	}

	metrics := server.Metrics()
	deadline := time.Now().Add(time.Second)
	for metrics.DeliveredMessages < 1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
		metrics = server.Metrics()
	}
	if metrics.PublishedMessages != 1 || metrics.PublishedBytes != 5 {
		t.Fatalf("published metrics = %#v, want one 5-byte message", metrics)
	}
	if metrics.DeliveredMessages != 1 || metrics.DeliveredBytes != 5 {
		t.Fatalf("delivered metrics = %#v, want one 5-byte message", metrics)
	}
	if metrics.DeliverySamples != 1 {
		t.Fatalf("delivery latency samples = %d, want 1", metrics.DeliverySamples)
	}

	cancel()
	select {
	case err := <-serveDone:
		if err != nil {
			t.Fatalf("Serve() error = %v, want nil", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Serve() did not stop after cancellation")
	}
	if metrics := server.Metrics(); metrics.ActiveConnections != 0 {
		t.Fatalf("active connections after shutdown = %d, want 0", metrics.ActiveConnections)
	}
}

func TestServerServeStopsActiveSessionsOnCancellation(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	b := broker.NewBroker(context.Background(), broker.NewRegistry())
	server := NewServer(&b)
	ctx, cancel := context.WithCancel(context.Background())

	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve(ctx, listener) }()

	client, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	cancel()
	select {
	case err := <-serveDone:
		if err != nil {
			t.Fatalf("Serve() error = %v, want nil", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Serve() did not stop after cancellation")
	}

	if err := client.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	_, err = io.ReadFull(client, make([]byte, protocol.HeaderSize))
	if err == nil {
		t.Fatal("client read succeeded after server cancellation")
	}
	if !errors.Is(err, net.ErrClosed) && !errors.Is(err, io.EOF) && !isTimeout(err) {
		t.Fatalf("client read error = %v, want closed connection", err)
	}
}

func TestServerServeRejectsNilListener(t *testing.T) {
	b := broker.NewBroker(context.Background(), broker.NewRegistry())
	server := NewServer(&b)

	if err := server.Serve(context.Background(), nil); err == nil {
		t.Fatal("Serve(nil) error = nil, want error")
	}
}

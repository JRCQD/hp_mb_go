package bus

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"hp_go/broker"
	"hp_go/protocol"
)

func TestSessionRunSubscribeBroadcastAndUnsubscribe(t *testing.T) {
	server, client := net.Pipe()
	t.Cleanup(func() {
		_ = client.Close()
		_ = server.Close()
	})

	registry := broker.NewRegistry()
	if _, err := registry.Create([]byte("events")); err != nil {
		t.Fatal(err)
	}
	b := broker.NewBroker(context.Background(), registry)
	session := NewSession(server, &b)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runDone := make(chan error, 1)
	go func() { runDone <- session.Run(ctx) }()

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

	writeSessionMessage(t, client, protocol.WireMessage{
		Type:  protocol.Unsubscribe,
		Topic: []byte("events"),
	})
	writeSessionMessage(t, client, protocol.WireMessage{
		Type:    protocol.BroadcastMessage,
		Topic:   []byte("events"),
		Payload: []byte("ignored"),
	})

	if err := client.SetReadDeadline(time.Now().Add(100 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	_, err := readSessionFrame(client)
	if !errors.Is(err, net.ErrClosed) && !isTimeout(err) {
		t.Fatalf("read after unsubscribe error = %v, want timeout", err)
	}
	_ = client.SetReadDeadline(time.Time{})

	cancel()
	select {
	case <-runDone:
	case <-time.After(time.Second):
		t.Fatal("Session.Run() did not stop after cancellation")
	}
}

func TestSessionRunPropagatesDispatchErrors(t *testing.T) {
	server, client := net.Pipe()
	t.Cleanup(func() {
		_ = client.Close()
		_ = server.Close()
	})

	registry := broker.NewRegistry()
	b := broker.NewBroker(context.Background(), registry)
	session := NewSession(server, &b)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runDone := make(chan error, 1)
	go func() { runDone <- session.Run(ctx) }()

	writeSessionMessage(t, client, protocol.WireMessage{
		Type:  protocol.Subscribe,
		Topic: []byte("missing"),
	})

	select {
	case err := <-runDone:
		if !errors.Is(err, broker.ErrNoSuchTopic) {
			t.Fatalf("Session.Run() error = %v, want %v", err, broker.ErrNoSuchTopic)
		}
	case <-time.After(time.Second):
		t.Fatal("Session.Run() did not return dispatch error")
	}
}

func TestSessionRunRejectsInvalidProtocolType(t *testing.T) {
	server, client := net.Pipe()
	t.Cleanup(func() {
		_ = client.Close()
		_ = server.Close()
	})

	registry := broker.NewRegistry()
	b := broker.NewBroker(context.Background(), registry)
	session := NewSession(server, &b)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runDone := make(chan error, 1)
	go func() { runDone <- session.Run(ctx) }()

	writeSessionFrame(t, client, []byte{255, 0, 0, 0, 0, 0})

	select {
	case err := <-runDone:
		if !errors.Is(err, protocol.ErrInvalidProtocolType) {
			t.Fatalf("Session.Run() error = %v, want %v", err, protocol.ErrInvalidProtocolType)
		}
	case <-time.After(time.Second):
		t.Fatal("Session.Run() did not reject invalid protocol type")
	}
}

func writeSessionMessage(t *testing.T, conn net.Conn, message protocol.WireMessage) {
	t.Helper()
	frame := make([]byte, message.EncodedSize())
	n, err := message.Encode(frame)
	if err != nil {
		t.Fatalf("Encode() error = %v", err)
	}
	writeSessionFrame(t, conn, frame[:n])
}

func writeSessionFrame(t *testing.T, conn net.Conn, frame []byte) {
	t.Helper()
	if _, err := conn.Write(frame); err != nil {
		t.Fatalf("Write() error = %v", err)
	}
}

func readSessionMessage(t *testing.T, conn net.Conn) protocol.WireMessage {
	t.Helper()
	frame, err := readSessionFrame(conn)
	if err != nil {
		t.Fatalf("Read() error = %v", err)
	}
	message, consumed, err := protocol.Decode(frame)
	if err != nil {
		t.Fatalf("Decode() error = %v", err)
	}
	if consumed != len(frame) {
		t.Fatalf("Decode() consumed %d bytes, want %d", consumed, len(frame))
	}
	return message
}

func readSessionFrame(conn net.Conn) ([]byte, error) {
	header := make([]byte, protocol.HeaderSize)
	if _, err := io.ReadFull(conn, header); err != nil {
		return nil, err
	}
	topicLength := int(header[1])
	payloadLength := int(binary.BigEndian.Uint32(header[2:]))
	frame := make([]byte, protocol.HeaderSize+topicLength+payloadLength)
	copy(frame, header)
	if _, err := io.ReadFull(conn, frame[protocol.HeaderSize:]); err != nil {
		return nil, err
	}
	return frame, nil
}

func isTimeout(err error) bool {
	if err == nil {
		return false
	}
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

package protocol

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"testing"
)

func TestDecode(t *testing.T) {
	tests := []struct {
		name        string
		messageType ProtocolType
		topic       []byte
		payload     []byte
	}{
		{
			name:        "broadcast message",
			messageType: BroadcastMessage,
			topic:       []byte("events"),
			payload:     []byte("hello"),
		},
		{
			name:        "create topic",
			messageType: CreateTopic,
			topic:       []byte("updates"),
			payload:     []byte("created"),
		},
		{
			name:        "delete topic",
			messageType: DeleteTopic,
			topic:       []byte("updates"),
			payload:     []byte("deleted"),
		},
		{
			name:        "subscribe",
			messageType: Subscribe,
			topic:       []byte("events"),
			payload:     []byte("subscriber"),
		},
		{
			name:        "unsubscribe",
			messageType: Unsubscribe,
			topic:       []byte("events"),
			payload:     []byte("subscriber"),
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			frame := encodeTestMessage(test.messageType, test.topic, test.payload)

			got, consumed, err := Decode(frame)
			if err != nil {
				t.Fatalf("Decode() error = %v", err)
			}
			if got.Type != test.messageType {
				t.Errorf("Decode() type = %d, want %d", got.Type, test.messageType)
			}
			if !bytes.Equal(got.Topic, test.topic) {
				t.Errorf("Decode() topic = %q, want %q", got.Topic, test.topic)
			}
			if !bytes.Equal(got.Payload, test.payload) {
				t.Errorf("Decode() payload = %q, want %q", got.Payload, test.payload)
			}
			if consumed != len(frame) {
				t.Errorf("Decode() consumed = %d, want %d", consumed, len(frame))
			}
		})
	}
}

func TestDecodeIncompleteHeader(t *testing.T) {
	_, consumed, err := Decode(make([]byte, HeaderSize-1))
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("Decode() error = %v, want %v", err, io.ErrUnexpectedEOF)
	}
	if consumed != 0 {
		t.Errorf("Decode() consumed = %d, want 0", consumed)
	}
}

func TestDecodeIncompleteTopic(t *testing.T) {
	frame := encodeTestMessage(BroadcastMessage, []byte("events"), []byte("hello"))
	frame = frame[:HeaderSize+len([]byte("events"))-1]

	_, consumed, err := Decode(frame)
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("Decode() error = %v, want %v", err, io.ErrUnexpectedEOF)
	}
	if consumed != 0 {
		t.Errorf("Decode() consumed = %d, want 0", consumed)
	}
}

func TestDecodeIncompletePayload(t *testing.T) {
	frame := encodeTestMessage(BroadcastMessage, []byte("events"), []byte("hello"))
	frame = frame[:len(frame)-1]

	_, consumed, err := Decode(frame)
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("Decode() error = %v, want %v", err, io.ErrUnexpectedEOF)
	}
	if consumed != 0 {
		t.Errorf("Decode() consumed = %d, want 0", consumed)
	}
}

func TestDecodeConsecutiveMessages(t *testing.T) {
	first := encodeTestMessage(BroadcastMessage, []byte("events"), []byte("hello"))
	second := encodeTestMessage(CreateTopic, []byte("updates"), []byte("created"))
	stream := append(first, second...)

	gotFirst, consumedFirst, err := Decode(stream)
	if err != nil {
		t.Fatalf("Decode() first message error = %v", err)
	}
	if !bytes.Equal(gotFirst.Topic, []byte("events")) || !bytes.Equal(gotFirst.Payload, []byte("hello")) {
		t.Errorf("Decode() first message = %#v, want events/hello", gotFirst)
	}
	if consumedFirst != len(first) {
		t.Errorf("Decode() first consumed = %d, want %d", consumedFirst, len(first))
	}

	gotSecond, consumedSecond, err := Decode(stream[consumedFirst:])
	if err != nil {
		t.Fatalf("Decode() second message error = %v", err)
	}
	if !bytes.Equal(gotSecond.Topic, []byte("updates")) || !bytes.Equal(gotSecond.Payload, []byte("created")) {
		t.Errorf("Decode() second message = %#v, want updates/created", gotSecond)
	}
	if consumedSecond != len(second) {
		t.Errorf("Decode() second consumed = %d, want %d", consumedSecond, len(second))
	}
}

func TestDecodeInvalidProtocolType(t *testing.T) {
	frame := encodeTestMessage(ProtocolType(255), []byte("events"), []byte("hello"))

	_, consumed, err := Decode(frame)
	if !errors.Is(err, ErrInvalidProtocolType) {
		t.Fatalf("Decode() error = %v, want %v", err, ErrInvalidProtocolType)
	}
	if consumed != 0 {
		t.Errorf("Decode() consumed = %d, want 0", consumed)
	}
}

var (
	benchmarkMessage WireMessage
	benchmarkBytes   int
)

func BenchmarkDecode(b *testing.B) {
	frame := encodeTestMessage(BroadcastMessage, []byte("events"), []byte("hello"))
	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		message, decodedBytes, err := Decode(frame)
		if err != nil {
			b.Fatal(err)
		}
		benchmarkMessage = message
		benchmarkBytes = decodedBytes
	}
}

func encodeTestMessage(messageType ProtocolType, topic, payload []byte) []byte {
	frame := make([]byte, HeaderSize+len(topic)+len(payload))
	frame[0] = byte(messageType)
	frame[1] = byte(len(topic))
	binary.BigEndian.PutUint32(frame[2:HeaderSize], uint32(len(payload)))
	copy(frame[HeaderSize:], topic)
	copy(frame[HeaderSize+len(topic):], payload)
	return frame
}

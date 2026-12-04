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

func TestWireMessageEncode(t *testing.T) {
	want := WireMessage{
		Type:    BroadcastMessage,
		Topic:   []byte("events"),
		Payload: []byte("hello"),
	}
	dst := make([]byte, want.EncodedSize()+4)

	encoded, err := want.Encode(dst)
	if err != nil {
		t.Fatalf("Encode() error = %v", err)
	}
	if encoded != want.EncodedSize() {
		t.Fatalf("Encode() bytes written = %d, want %d", encoded, want.EncodedSize())
	}

	got, consumed, err := Decode(dst[:encoded])
	if err != nil {
		t.Fatalf("Decode() error = %v", err)
	}
	if consumed != encoded {
		t.Errorf("Decode() consumed = %d, want %d", consumed, encoded)
	}
	if got.Type != want.Type || !bytes.Equal(got.Topic, want.Topic) || !bytes.Equal(got.Payload, want.Payload) {
		t.Errorf("Decode(Encode(message)) = %#v, want %#v", got, want)
	}
}

func TestWireMessageEncodeErrors(t *testing.T) {
	tests := []struct {
		name    string
		message WireMessage
		buffer  int
		wantErr error
	}{
		{
			name:    "invalid protocol type",
			message: WireMessage{Type: ProtocolType(255)},
			wantErr: ErrInvalidProtocolType,
		},
		{
			name:    "topic too large",
			message: WireMessage{Topic: bytes.Repeat([]byte("t"), MaxTopicSize+1)},
			wantErr: ErrTopicTooLarge,
		},
		{
			name:    "payload too large",
			message: WireMessage{Payload: bytes.Repeat([]byte("p"), MaxPayloadSize+1)},
			wantErr: ErrPayloadTooLarge,
		},
		{
			name:    "short destination",
			message: WireMessage{Topic: []byte("events"), Payload: []byte("hello")},
			buffer:  HeaderSize,
			wantErr: io.ErrShortBuffer,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			dst := make([]byte, test.buffer)
			_, err := test.message.Encode(dst)
			if !errors.Is(err, test.wantErr) {
				t.Fatalf("Encode() error = %v, want %v", err, test.wantErr)
			}
		})
	}
}

func TestWireMessageEncodeBoundarySizes(t *testing.T) {
	want := WireMessage{
		Type:    BroadcastMessage,
		Topic:   bytes.Repeat([]byte("t"), MaxTopicSize),
		Payload: bytes.Repeat([]byte("p"), MaxPayloadSize),
	}
	dst := make([]byte, want.EncodedSize())

	encoded, err := want.Encode(dst)
	if err != nil {
		t.Fatalf("Encode() error = %v", err)
	}
	if encoded != len(dst) {
		t.Fatalf("Encode() bytes written = %d, want %d", encoded, len(dst))
	}

	got, consumed, err := Decode(dst)
	if err != nil {
		t.Fatalf("Decode() error = %v", err)
	}
	if consumed != len(dst) || len(got.Topic) != MaxTopicSize || len(got.Payload) != MaxPayloadSize {
		t.Fatalf("Decode() consumed %d, topic %d, payload %d; want %d, %d, %d", consumed, len(got.Topic), len(got.Payload), len(dst), MaxTopicSize, MaxPayloadSize)
	}
}

func TestWireMessageEmptyFields(t *testing.T) {
	want := WireMessage{Type: CreateTopic}
	dst := make([]byte, want.EncodedSize())

	encoded, err := want.Encode(dst)
	if err != nil {
		t.Fatalf("Encode() error = %v", err)
	}
	got, consumed, err := Decode(dst[:encoded])
	if err != nil {
		t.Fatalf("Decode() error = %v", err)
	}
	if consumed != HeaderSize || len(got.Topic) != 0 || len(got.Payload) != 0 {
		t.Fatalf("Decode() = %#v, consumed %d; want empty fields and consumed %d", got, consumed, HeaderSize)
	}
}

func TestWireMessageNil(t *testing.T) {
	var message *WireMessage
	if got := message.EncodedSize(); got != 0 {
		t.Errorf("EncodedSize() = %d, want 0", got)
	}
	if _, err := message.Encode(nil); !errors.Is(err, ErrNilWireMessage) {
		t.Errorf("Encode() error = %v, want %v", err, ErrNilWireMessage)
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

func TestDecodePayloadTooLarge(t *testing.T) {
	frame := make([]byte, HeaderSize)
	binary.BigEndian.PutUint32(frame[2:HeaderSize], MaxPayloadSize+1)

	_, consumed, err := Decode(frame)
	if !errors.Is(err, ErrPayloadTooLarge) {
		t.Fatalf("Decode() error = %v, want %v", err, ErrPayloadTooLarge)
	}
	if consumed != 0 {
		t.Errorf("Decode() consumed = %d, want 0", consumed)
	}
}

func FuzzDecodeNeverPanics(f *testing.F) {
	f.Add(encodeTestMessage(BroadcastMessage, []byte("events"), []byte("hello")))
	f.Add(make([]byte, HeaderSize))

	f.Fuzz(func(t *testing.T, src []byte) {
		_, _, _ = Decode(src)
	})
}

var (
	benchmarkMessage WireMessage
	benchmarkBytes   int
)

func BenchmarkDecode(b *testing.B) {
	frame := encodeTestMessage(BroadcastMessage, []byte("events"), []byte("hello"))
	b.ReportAllocs()
	b.ResetTimer()

	for b.Loop() {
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

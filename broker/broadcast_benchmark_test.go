package broker

import (
	"bytes"
	"strconv"
	"testing"
	"sync"
	"fmt"
	"hp_go/protocol"
	"hp_go/subscriber"
)

func BenchmarkBroadcast(b *testing.B) {
	for _, subscriberCount := range []int{1, 8, 64, 256} {
		for _, payloadSize := range []int{32, 1024} {
			b.Run("subscribers="+strconv.Itoa(subscriberCount)+"/payload="+strconv.Itoa(payloadSize), func(b *testing.B) {
				benchmarkBroadcast(b, subscriberCount, payloadSize)
			})
		}
	}
}

func benchmarkBroadcast(b *testing.B, subscriberCount, payloadSize int) {
	topic := []byte("events")
	payload := bytes.Repeat([]byte("x"), payloadSize)
	broker := &Broker{topics: NewRegistry()}

	if _, err := broker.topics.Create(topic); err != nil {
		b.Fatalf("Create() error = %v", err)
	}

	subscribers := make([]*subscriber.Subscriber, subscriberCount)
	for index := range subscribers {
		subscribers[index] = subscriber.NewSubscriber(1)
		if err := broker.Subscribe(topic, subscribers[index]); err != nil {
			b.Fatalf("Subscribe() error = %v", err)
		}
	}

	wireMessage := protocol.WireMessage{
		Type:    protocol.BroadcastMessage,
		Topic:   topic,
		Payload: payload,
	}

	if err := broker.Dispatch(wireMessage, nil); err != nil {
		b.Fatalf("Dispatch() error = %v", err)
	}
	for index, sub := range subscribers {
		message := <-sub.Queue
		if !bytes.Equal(message.Topic, topic) || !bytes.Equal(message.Message, payload) {
			b.Fatalf("subscriber %d received %#v, want topic %q and payload of %d bytes", index, message, topic, len(payload))
		}
	}

	b.ReportAllocs()
	b.SetBytes(int64(payloadSize * subscriberCount))
	b.ResetTimer()

	for b.Loop() {
		if err := broker.Dispatch(wireMessage, nil); err != nil {
			b.Fatal(err)
		}
		for _, sub := range subscribers {
			<-sub.Queue
		}
	}
}

func BenchmarkBroadcastConcurrent(b *testing.B) {
    for _, subscriberCount := range []int{1, 8, 64, 256} {
        for _, capacity := range []int{1, 128, 1024} {
            b.Run(
                fmt.Sprintf("subs=%d/cap=%d", subscriberCount, capacity),
                func(b *testing.B) {
                    benchmarkBroadcastConcurrent(
                        b, subscriberCount, capacity, 1024,
                    )
                },
            )
        }
    }
}

func benchmarkBroadcastConcurrent(
    b *testing.B,
    subscriberCount int,
    capacity int,
    payloadSize int,
) {
    topic := []byte("events")
    payload := bytes.Repeat([]byte("x"), payloadSize)

    broker := &Broker{topics: NewRegistry()}

    if _, err := broker.topics.Create(topic); err != nil {
        b.Fatal(err)
    }

    subscribers := make([]*subscriber.Subscriber, subscriberCount)
    received := make([]int, subscriberCount)

    var wg sync.WaitGroup
    var ready sync.WaitGroup

    wg.Add(subscriberCount)
    ready.Add(subscriberCount)

    for i := range subscribers {
        sub := subscriber.NewSubscriber(capacity)
        subscribers[i] = sub

        if err := broker.Subscribe(topic, sub); err != nil {
            b.Fatal(err)
        }
    }

    for i, sub := range subscribers {
        go func(index int, s *subscriber.Subscriber) {
            defer wg.Done()

            count := 0
            ready.Done()

            for range s.Queue {
                count++
            }

            received[index] = count
        }(i, sub)
    }

    wireMessage := protocol.WireMessage{
        Type:    protocol.BroadcastMessage,
        Topic:   topic,
        Payload: payload,
    }

    ready.Wait()

    b.ReportAllocs()
    b.SetBytes(int64(payloadSize * subscriberCount))
    b.ResetTimer()

    var dispatchErr error

    for range b.N {
        dispatchErr = broker.Dispatch(wireMessage, nil)
        if dispatchErr != nil {
            break
        }
    }

    for _, sub := range subscribers {
        close(sub.Queue)
    }

    wg.Wait()
    b.StopTimer()

    if dispatchErr != nil {
        b.Fatal(dispatchErr)
    }

    totalReceived := int64(0)

    for i, count := range received {
        if count != b.N {
            b.Fatalf(
                "subscriber %d received %d messages, expected %d",
                i, count, b.N,
            )
        }

        totalReceived += int64(count)
    }

    elapsed := b.Elapsed()

    b.ReportMetric(
        float64(b.N)/elapsed.Seconds(),
        "broadcasts/s",
    )

    b.ReportMetric(
        float64(totalReceived)/elapsed.Seconds(),
        "deliveries/s",
    )

    b.ReportMetric(
        float64(elapsed.Nanoseconds())/float64(totalReceived),
        "ns/delivery",
    )
}
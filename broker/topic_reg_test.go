package broker

import (
	"errors"
	"math/rand"
	"strconv"
	"sync"
	"testing"

	"hp_go/subscriber"
)

func TestTopicRegistryCreateAndGet(t *testing.T) {
	registry := newTestTopicRegistry()
	name := []byte("events")

	created, err := registry.Create(name)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	if created.Name != string(name) {
		t.Errorf("Create() topic name = %q, want %q", created.Name, name)
	}

	got, ok := registry.Get(name)
	if !ok {
		t.Fatal("Get() found = false, want true")
	}
	if got != created {
		t.Errorf("Get() returned %p, want created topic %p", got, created)
	}
}

func TestTopicRegistryCreateIsIdempotent(t *testing.T) {
	registry := newTestTopicRegistry()
	name := []byte("events")

	first, err := registry.Create(name)
	if err != nil {
		t.Fatal(err)
	}
	second, err := registry.Create(name)
	if err != nil {
		t.Fatal(err)
	}

	if second != first {
		t.Fatal("duplicate Create() returned a different topic")
	}
	if got := registry.Len(); got != 1 {
		t.Errorf("Len() after duplicate Create() = %d, want 1", got)
	}
}

func TestTopicRegistryLen(t *testing.T) {
	registry := newTestTopicRegistry()

	for _, name := range []string{"events", "updates"} {
		if _, err := registry.Create([]byte(name)); err != nil {
			t.Fatalf("Create(%q) error = %v", name, err)
		}
	}

	if got := registry.Len(); got != 2 {
		t.Errorf("Len() = %d, want 2", got)
	}
}

func TestTopicRegistryLenDecrementsOnDelete(t *testing.T) {
	registry := newTestTopicRegistry()
	names := [][]byte{[]byte("events"), []byte("updates"), []byte("alerts")}

	for _, name := range names {
		if _, err := registry.Create(name); err != nil {
			t.Fatalf("Create(%q) error = %v", name, err)
		}
	}

	for index, name := range names {
		want := len(names) - index - 1
		registry.Delete(name)

		if got := registry.Len(); got != want {
			t.Errorf("Len() after Delete(%q) = %d, want %d", name, got, want)
		}
	}

	registry.Delete([]byte("missing"))
	if got := registry.Len(); got != 0 {
		t.Errorf("Len() after deleting a missing topic = %d, want 0", got)
	}
}

func TestTopicRegistryDelete(t *testing.T) {
	registry := newTestTopicRegistry()
	name := []byte("events")

	if _, err := registry.Create(name); err != nil {
		t.Fatalf("Create() error = %v", err)
	}

	registry.Delete(name)

	if _, ok := registry.Get(name); ok {
		empty := registry.Len()
		t.Errorf("Get() found = true after Delete(), registry length = %d", empty)
	}
	if got := registry.Len(); got != 0 {
		t.Errorf("Len() after Delete() = %d, want 0", got)
	}
}

func TestTopicRegistryDeleteAndRecreateStartsEmpty(t *testing.T) {
	registry := newTestTopicRegistry()
	name := []byte("events")
	oldSubscriber := subscriber.NewSubscriber(1)

	if _, err := registry.Create(name); err != nil {
		t.Fatal(err)
	}
	if err := registry.Subscribe(name, oldSubscriber); err != nil {
		t.Fatal(err)
	}
	registry.Delete(name)

	if _, err := registry.Create(name); err != nil {
		t.Fatal(err)
	}
	if err := registry.Broadcast(name, []byte("new")); err != nil {
		t.Fatal(err)
	}

	select {
	case got := <-oldSubscriber.Queue:
		t.Fatalf("old subscriber received message after topic recreation: %#v", got)
	default:
	}
}

func TestTopicRegistryMissingTopicErrors(t *testing.T) {
	registry := newTestTopicRegistry()
	name := []byte("missing")
	sub := subscriber.NewSubscriber(1)

	if err := registry.Broadcast(name, []byte("hello")); !errors.Is(err, ErrNoSuchTopic) {
		t.Errorf("Broadcast() error = %v, want %v", err, ErrNoSuchTopic)
	}
	if err := registry.Subscribe(name, sub); !errors.Is(err, ErrNoSuchTopic) {
		t.Errorf("Subscribe() error = %v, want %v", err, ErrNoSuchTopic)
	}
}

func TestTopicRegistryUnsubscribeNonMember(t *testing.T) {
	registry := newTestTopicRegistry()
	name := []byte("events")
	if _, err := registry.Create(name); err != nil {
		t.Fatal(err)
	}

	if err := registry.Unsubscribe(name, subscriber.NewSubscriber(1)); err != nil {
		t.Fatalf("Unsubscribe() error = %v, want nil", err)
	}
}

func TestTopicRegistryConcurrentBroadcastAndSubscription(t *testing.T) {
	registry := newTestTopicRegistry()
	name := []byte("events")
	if _, err := registry.Create(name); err != nil {
		t.Fatal(err)
	}

	primary := subscriber.NewSubscriber(512)
	if err := registry.Subscribe(name, primary); err != nil {
		t.Fatal(err)
	}

	const (
		broadcasters   = 4
		messagesPerRun = 100
	)
	var wg sync.WaitGroup
	errCh := make(chan error, broadcasters)

	for range broadcasters {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range messagesPerRun {
				if err := registry.Broadcast(name, []byte("hello")); err != nil {
					errCh <- err
					return
				}
			}
		}()
	}

	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			temporary := subscriber.NewSubscriber(broadcasters * messagesPerRun)
			for range messagesPerRun {
				if err := registry.Subscribe(name, temporary); err != nil {
					errCh <- err
					return
				}
				if err := registry.Unsubscribe(name, temporary); err != nil {
					errCh <- err
					return
				}
			}
		}()
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Errorf("concurrent registry operation error = %v", err)
	}

	if got := len(primary.Queue); got != broadcasters*messagesPerRun {
		t.Errorf("primary subscriber received %d messages, want %d", got, broadcasters*messagesPerRun)
	}
}

func newTestTopicRegistry() *TopicRegistry {
	registry := NewRegistry()
	return &registry
}

var benchmarkTopic *Topic

func BenchmarkTopicRegistryGet(b *testing.B) {
	for _, topicCount := range []int{10, 100, 100_000} {
		b.Run(strconv.Itoa(topicCount), func(b *testing.B) {
			registry := newTestTopicRegistry()
			for index := 0; index < topicCount; index++ {
				name := []byte(strconv.Itoa(index))
				if _, err := registry.Create(name); err != nil {
					b.Fatalf("Create(%q) error = %v", name, err)
				}
			}

			target := []byte(strconv.Itoa(topicCount / 2))
			b.ReportAllocs()
			b.ResetTimer()

			for range b.N {
				topic, ok := registry.Get(target)
				if !ok {
					b.Fatal("Get() found = false, want true")
				}
				benchmarkTopic = topic
			}
		})
	}
}

func BenchmarkTopicRegistryGetRandom(b *testing.B) {
	for _, topicCount := range []int{10, 100, 100_000} {
		b.Run(strconv.Itoa(topicCount), func(b *testing.B) {
			registry := newTestTopicRegistry()
			for index := 0; index < topicCount; index++ {
				name := []byte(benchmarkTopicName(index))
				if _, err := registry.Create(name); err != nil {
					b.Fatalf("Create(%q) error = %v", name, err)
				}
			}

			lookupCount := min(topicCount, 200)
			lookupNames := make([][]byte, lookupCount)
			for index := range lookupNames {
				lookupNames[index] = []byte(benchmarkTopicName(index))
			}
			lookupOrder := rand.New(rand.NewSource(1)).Perm(lookupCount)

			b.ReportAllocs()
			b.ResetTimer()

			b.RunParallel(func(pb *testing.PB) {
				lookupIndex := 0
				for pb.Next() {
					name := lookupNames[lookupOrder[lookupIndex%lookupCount]]
					topic, ok := registry.Get(name)
					if !ok || topic == nil || topic.Name == "" {
						b.Errorf("Get(%q) found = %v, topic = %#v; want an existing topic", name, ok, topic)
						return
					}
					lookupIndex++
				}
			})
		})
	}
}

func benchmarkTopicName(index int) string {
	return "topic-" + strconv.Itoa(index)
}

package broker

import (
	"math/rand"
	"strconv"
	"testing"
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

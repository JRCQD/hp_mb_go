package broker

import (
	"sync"
	"sync/atomic"
	"hp_go/subscriber"
)


type Topic struct {
	Name string
	subscribers []*subscriber.Subscriber
	mu sync.RWMutex
}

type TopicRegistry struct {
	topics sync.Map
	len atomic.Uint64
}

func NewRegistry() TopicRegistry {
	return TopicRegistry{sync.Map{}, atomic.Uint64{}}
}

func (r *TopicRegistry) Create(name []byte) (*Topic, error) {
	topic := &Topic{Name: string(name)}
	actual, loaded := r.topics.LoadOrStore(topic.Name, topic)

	if loaded {
		return actual.(*Topic), nil
	}
	r.len.Add(1)
	return topic, nil
}

func (r *TopicRegistry) Get(name []byte) (*Topic, bool) {
	topic, exists := r.topics.Load(string(name))
	if !exists {
		return nil, exists
	}
	return topic.(*Topic), exists
}

func (r *TopicRegistry) Delete(name []byte) {
    _, loaded := r.topics.LoadAndDelete(string(name))

    if loaded {
        r.len.Add(^uint64(0))
    }
}

func (r *TopicRegistry) Len() int {
	// Len will eventually be correct, but isn't strongly consistent.
	return int(r.len.Load())
}
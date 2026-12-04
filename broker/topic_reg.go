package broker

import (
	"errors"
	"hp_go/protocol"
	"hp_go/subscriber"
	"sync"
	"sync/atomic"
)

var ErrNoSuchTopic = errors.New("No topic with given name")

type Topic struct {
	Name        string
	subscribers []*subscriber.Subscriber
	mu          sync.RWMutex
}

func (t *Topic) broadcast(msg protocol.Message) {
	t.mu.RLock()
	defer t.mu.RUnlock()

	for _, sub := range t.subscribers {
		sub.Queue <- msg
	}
}

func (t *Topic) subscribe(subscriber *subscriber.Subscriber) {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.subscribers = append(t.subscribers, subscriber)
}

func (t *Topic) unsubscribe(subscriber *subscriber.Subscriber) {
	t.mu.Lock()
	defer t.mu.Unlock()

	writeIndex := 0
	for _, candidate := range t.subscribers {
		if candidate != subscriber {
			t.subscribers[writeIndex] = candidate
			writeIndex++
		}
	}

	clear(t.subscribers[writeIndex:])
	t.subscribers = t.subscribers[:writeIndex]
}

type TopicRegistry struct {
	topics sync.Map
	len    atomic.Uint64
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

func (r *TopicRegistry) Subscribe(name []byte, subscriber *subscriber.Subscriber) error {
	topic, exists := r.Get(name)
	if exists {
		topic.subscribe(subscriber)
	} else {
		return ErrNoSuchTopic
	}
	return nil
}

func (r *TopicRegistry) Unsubscribe(name []byte, subscriber *subscriber.Subscriber) error {
	topic, exists := r.Get(name)
	if !exists {
		return ErrNoSuchTopic
	}

	topic.unsubscribe(subscriber)
	return nil
}

func (r *TopicRegistry) Len() int {
	// Len will eventually be correct, but isn't strongly consistent.
	return int(r.len.Load())
}

func (r *TopicRegistry) Broadcast(name []byte, payload []byte) error {
	topic, exists := r.Get(name)
	if !exists {
		return ErrNoSuchTopic
	}

	topic.broadcast(protocol.Message{
		Topic:   name,
		Message: payload,
	})

	return nil
}

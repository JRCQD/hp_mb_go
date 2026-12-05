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
	subscribers map[*subscriber.Subscriber]struct{}
	mu          sync.RWMutex
}

func (t *Topic) broadcast(msg protocol.Message) {
	t.mu.RLock()
	defer t.mu.RUnlock()

	for sub := range t.subscribers {
		sub.Queue <- msg
	}
}

func (t *Topic) subscribe(sub *subscriber.Subscriber) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.subscribers == nil {
		t.subscribers = make(map[*subscriber.Subscriber]struct{})
	}
	t.subscribers[sub] = struct{}{}
}

func (t *Topic) Unsubscribe(subscriber *subscriber.Subscriber) {
	t.mu.Lock()
	defer t.mu.Unlock()

	delete(t.subscribers, subscriber)
}

type TopicRegistry struct {
	topics sync.Map
	len    atomic.Uint64
}

func NewRegistry() *TopicRegistry {
	return &TopicRegistry{sync.Map{}, atomic.Uint64{}}
}

func (r *TopicRegistry) Create(name []byte) (*Topic, error) {
	topic := &Topic{
		Name:        string(name),
		subscribers: make(map[*subscriber.Subscriber]struct{}),
	}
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

func (r *TopicRegistry) Subscribe(name []byte, subscriber *subscriber.Subscriber) (*Topic, error) {
	topic, exists := r.Get(name)
	if exists {
		topic.subscribe(subscriber)
	} else {
		return topic, ErrNoSuchTopic
	}
	return topic, nil
}

func (r *TopicRegistry) Unsubscribe(name []byte, subscriber *subscriber.Subscriber) error {
	topic, exists := r.Get(name)
	if !exists {
		return ErrNoSuchTopic
	}

	topic.Unsubscribe(subscriber)
	return nil
}

func (r *TopicRegistry) Len() int {
	// Len will eventually be correct, but isn't strongly consistent.
	return int(r.len.Load())
}

func (r *TopicRegistry) Broadcast(name []byte, payload []byte) error {
	return r.BroadcastMessage(protocol.Message{Topic: name, Message: payload})
}

func (r *TopicRegistry) BroadcastMessage(msg protocol.Message) error {
	topic, exists := r.Get(msg.Topic)
	if !exists {
		return ErrNoSuchTopic
	}

	topic.broadcast(msg)

	return nil
}

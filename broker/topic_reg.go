package broker

import "sync"


type Topic struct {
	Name string
}

type TopicRegistry struct {
	sync.RWMutex
	topics map[string] *Topic
}

func NewRegistry() TopicRegistry {
	return TopicRegistry{sync.RWMutex{}, map[string]*Topic{}}
}

func (r *TopicRegistry) Create(name []byte) (*Topic, error) {
	// Construct topic outside of critical section. We only need to acquire
	// a lock once we intend to modify the topic HashMap
	topic := Topic{Name: string(name)}
	r.RWMutex.Lock()
	defer r.RWMutex.Unlock()
	r.topics[topic.Name] = &topic
	return &topic, nil
}

func (r *TopicRegistry) Get(name []byte) (*Topic, bool) {
	r.RWMutex.RLock()
	defer r.RWMutex.RUnlock()
	topic, exists := r.topics[string(name)]
	return topic, exists
}

func (r *TopicRegistry) Delete(name []byte) {
	r.RWMutex.Lock()
	defer r.RWMutex.Unlock()
	delete(r.topics, string(name))
}

func (r *TopicRegistry) Len() int {
	r.RWMutex.RLock()
	defer r.RWMutex.RUnlock()
	return len(r.topics)
}
package broker

import "sync"


type Topic struct {
	Name string
}

type TopicRegistry struct {
	topics sync.Map
}

func NewRegistry() TopicRegistry {
	return TopicRegistry{sync.Map{}}
}

func (r *TopicRegistry) Create(name []byte) (*Topic, error) {
	topic := Topic{Name: string(name)}
	r.topics.Store(topic.Name, &topic)
	return &topic, nil
}

func (r *TopicRegistry) Get(name []byte) (*Topic, bool) {
	topic, exists := r.topics.Load(string(name))
	if !exists {
		return nil, exists
	}
	return topic.(*Topic), exists
}

func (r *TopicRegistry) Delete(name []byte) {
	r.topics.Delete(string(name))
}

func (r *TopicRegistry) Len() int {
	return 1
}
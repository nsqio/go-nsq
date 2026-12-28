package nsq

import "time"

// Publisher is the publishing behavior common to Producer and ProducerPool
type Publisher interface {
	// Publish synchronously publishes a message body to the specified topic
	Publish(topic string, body []byte) error
}

type DeferredPublisher interface {
	// DeferredPublish is Publish where the message will queue at the channel
	// level until the delay expires
	DeferredPublish(topic string, delay time.Duration, body []byte) error
}

// MultiPublisher publishes a slice of message bodies in a single command
type MultiPublisher interface {
	// MultiPublish is Publish for a slice of message bodies
	MultiPublish(topic string, body [][]byte) error
}

var (
	_ Publisher         = (*Producer)(nil)
	_ Publisher         = (*ProducerPool)(nil)
	_ DeferredPublisher = (*Producer)(nil)
	_ DeferredPublisher = (*ProducerPool)(nil)
	_ MultiPublisher    = (*Producer)(nil)
	_ MultiPublisher    = (*ProducerPool)(nil)
)

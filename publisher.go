package nsq

import (
	"context"
	"time"
)

// Publisher is the publishing behavior common to Producer and ProducerPool
type Publisher interface {
	// Publish calls PublishWithContext with context.Background
	Publish(topic string, body []byte) error
	// PublishWithContext synchronously publishes a message body to the specified topic
	PublishWithContext(ctx context.Context, topic string, body []byte) error
}

// DeferredPublisher publishes messages that are delivered after a delay
type DeferredPublisher interface {
	// DeferredPublish calls DeferredPublishWithContext with context.Background
	DeferredPublish(topic string, delay time.Duration, body []byte) error
	// DeferredPublishWithContext is PublishWithContext where the message will queue at the channel
	// level until the delay expires
	DeferredPublishWithContext(ctx context.Context, topic string, delay time.Duration, body []byte) error
}

// MultiPublisher publishes a slice of message bodies in a single command
type MultiPublisher interface {
	// MultiPublish calls MultiPublishWithContext with context.Background
	MultiPublish(topic string, body [][]byte) error
	// MultiPublishWithContext is PublishWithContext for a slice of message bodies
	MultiPublishWithContext(ctx context.Context, topic string, body [][]byte) error
}

var (
	_ Publisher         = (*Producer)(nil)
	_ Publisher         = (*ProducerPool)(nil)
	_ DeferredPublisher = (*Producer)(nil)
	_ DeferredPublisher = (*ProducerPool)(nil)
	_ MultiPublisher    = (*Producer)(nil)
	_ MultiPublisher    = (*ProducerPool)(nil)
)

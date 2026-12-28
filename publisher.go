package nsq

import "time"

// Publisher is the publishing behavior common to Producer and ProducerPool
type Publisher interface {
	// Publish synchronously publishes a message body to the specified topic
	Publish(topic string, body []byte) error

	// PublishAsync publishes a message body to the specified topic without
	// waiting for the response.
	//
	// If it returns nil, one ProducerTransaction with the result and the
	// supplied args is sent to doneChan (if not nil). If it returns an error,
	// nothing is sent. The body must not be modified until the result arrives.
	PublishAsync(topic string, body []byte, doneChan chan *ProducerTransaction, args ...interface{}) error
}

type DeferredPublisher interface {
	// DeferredPublish is Publish where the message will queue at the channel
	// level until the delay expires
	DeferredPublish(topic string, delay time.Duration, body []byte) error
	// DeferredPublishAsync is DeferredPublish where the message will queue at the channel
	// level until the delay expires, without waiting for the response.
	DeferredPublishAsync(topic string, delay time.Duration, body []byte, doneChan chan *ProducerTransaction, args ...interface{}) error
}

var (
	_ Publisher         = (*Producer)(nil)
	_ Publisher         = (*ProducerPool)(nil)
	_ DeferredPublisher = (*Producer)(nil)
	_ DeferredPublisher = (*ProducerPool)(nil)
)

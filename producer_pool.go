package nsq

import (
	"context"
	"errors"
	"sync/atomic"
	"time"
)

// defaultMaxAttempts is the MaxAttempts set by NewProducerPool
const defaultMaxAttempts = 3

var (
	errNoProducers  = errors.New("no producers")
	errInvalidTopic = errors.New("invalid topic name")
)

// ProducerPool provides a round robin publish to a pool of producers with built in retry
//
// A failed publish is transparently retried against the next producer in the pool.
// A message can be delivered more than once if a publish fails after `nsqd` has
// already accepted it.
//
// The context passed to a publish bounds the call as a whole, not each attempt.
// Once it is done no further producers are tried.
type ProducerPool struct {
	Producers []*Producer

	// MaxAttempts is the maximum number of producers a single publish is tried
	// against. A value <= 0 (or larger than the pool) tries each producer once.
	MaxAttempts int

	next uint32
}

// NewProducerPool returns a ProducerPool with a Producer for each of the specified addresses
//
// A nil config is equivalent to NewConfig()
func NewProducerPool(addrs []string, cfg *Config) (*ProducerPool, error) {
	if len(addrs) == 0 {
		return nil, errNoProducers
	}
	if cfg == nil {
		cfg = NewConfig()
	}
	p := &ProducerPool{
		Producers:   make([]*Producer, len(addrs)),
		MaxAttempts: defaultMaxAttempts,
	}
	for i, a := range addrs {
		np, err := NewProducer(a, cfg)
		if err != nil {
			return nil, err
		}
		p.Producers[i] = np
	}
	return p, nil
}

// Publish calls [ProducerPool.PublishWithContext] with [context.Background].
func (p *ProducerPool) Publish(topic string, body []byte) error {
	return p.PublishWithContext(context.Background(), topic, body)
}

// PublishWithContext does a round-robin publish. If a publish fails it is retried sequentially
// against the next producers in the pool, up to MaxAttempts in total.
// The error from the last attempt is returned.
//
// See [Producer] for how ctx applies to an attempt.
func (p *ProducerPool) PublishWithContext(ctx context.Context, topic string, body []byte) error {
	return p.retry(ctx, topic, func(producer *Producer) error {
		return producer.PublishWithContext(ctx, topic, body)
	})
}

// DeferredPublish calls [ProducerPool.DeferredPublishWithContext] with [context.Background].
func (p *ProducerPool) DeferredPublish(topic string, delay time.Duration, body []byte) error {
	return p.DeferredPublishWithContext(context.Background(), topic, delay, body)
}

// DeferredPublishWithContext is PublishWithContext where the message will queue at the channel
// level until the delay expires
func (p *ProducerPool) DeferredPublishWithContext(ctx context.Context, topic string, delay time.Duration, body []byte) error {
	return p.retry(ctx, topic, func(producer *Producer) error {
		return producer.DeferredPublishWithContext(ctx, topic, delay, body)
	})
}

// MultiPublish calls [ProducerPool.MultiPublishWithContext] with [context.Background].
func (p *ProducerPool) MultiPublish(topic string, body [][]byte) error {
	return p.MultiPublishWithContext(context.Background(), topic, body)
}

// MultiPublishWithContext is PublishWithContext for a slice of message bodies
func (p *ProducerPool) MultiPublishWithContext(ctx context.Context, topic string, body [][]byte) error {
	return p.retry(ctx, topic, func(producer *Producer) error {
		return producer.MultiPublishWithContext(ctx, topic, body)
	})
}

// Stop stops every Producer in the pool
//
// NOTE: this blocks until completion
func (p *ProducerPool) Stop() {
	for _, producer := range p.Producers {
		producer.Stop()
	}
}

// pick returns the index of the next producer in round-robin order and the
// number of producers to try. The pool must not be empty.
func (p *ProducerPool) pick() (start, attempts int) {
	l := len(p.Producers)
	attempts = p.MaxAttempts
	if attempts <= 0 || attempts > l {
		attempts = l
	}
	// modulo before converting so that the index is not negative on 32-bit
	start = int((atomic.AddUint32(&p.next, 1) - 1) % uint32(l))
	return start, attempts
}

// retry calls publish with successive producers until it succeeds
//
// An invalid topic is rejected up front; no nsqd can accept it, and each one
// closes the connection when sent it.
func (p *ProducerPool) retry(ctx context.Context, topic string, publish func(*Producer) error) error {
	if len(p.Producers) == 0 {
		return errNoProducers
	}
	if !IsValidTopicName(topic) {
		return errInvalidTopic
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	start, attempts := p.pick()

	var err error
	for attempt := 0; attempt < attempts; attempt++ {
		producer := p.Producers[(start+attempt)%len(p.Producers)]
		if err = publish(producer); err == nil {
			return nil
		}
		if ctx.Err() != nil {
			break
		}
		producer.log(LogLevelWarning, event("publish error",
			"nsqd", producer.addr, "topic", topic, "attempt", attempt+1, "error", err),
			"(%s) publish error - %s", producer.addr, err)
	}
	return err
}

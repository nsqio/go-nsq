package nsq

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

type poolNode int

const (
	nodeOK      poolNode = iota
	nodeStopped          // publish fails before the command is sent
	nodeError            // nsqd responds with an error
)

func newTestPool(t *testing.T, nodes ...poolNode) *ProducerPool {
	p := &ProducerPool{}
	for _, node := range nodes {
		config := NewConfig()
		config.Logger = nullLogger
		w, err := NewProducer("127.0.0.1:0", config)
		if err != nil {
			t.Fatal(err)
		}
		if node == nodeStopped {
			w.Stop()
		} else {
			conn := newMockProducerConn(&producerConnDelegate{w}).(*mockProducerConn)
			if node == nodeError {
				conn.pubErr = "E_PUB_FAILED"
			}
			w.conn = conn
			w.closeChan = make(chan int)
			atomic.StoreInt32(&w.state, StateConnected)
			w.wg.Add(1)
			go w.router()
		}
		p.Producers = append(p.Producers, w)
	}
	t.Cleanup(p.Stop)
	return p
}

func TestProducerPoolPublish(t *testing.T) {
	tests := []struct {
		name        string
		nodes       []poolNode
		maxAttempts int
		ok          bool
	}{
		{"healthy", []poolNode{nodeOK, nodeOK}, 3, true},
		{"retries past failures", []poolNode{nodeStopped, nodeError, nodeOK}, 3, true},
		{"limited by MaxAttempts", []poolNode{nodeStopped, nodeError, nodeOK}, 2, false},
		{"unlimited MaxAttempts", []poolNode{nodeError, nodeError, nodeError, nodeOK}, 0, true},
		{"all fail", []poolNode{nodeStopped, nodeError}, 3, false},
	}
	publishers := map[string]func(*testing.T, *ProducerPool) error{
		"Publish": func(t *testing.T, p *ProducerPool) error {
			return p.Publish("topic", []byte("body"))
		},
		"DeferredPublish": func(t *testing.T, p *ProducerPool) error {
			return p.DeferredPublish("topic", time.Second, []byte("body"))
		},
		"MultiPublish": func(t *testing.T, p *ProducerPool) error {
			return p.MultiPublish("topic", [][]byte{[]byte("body")})
		},
	}
	for method, publish := range publishers {
		for _, tc := range tests {
			t.Run(method+"/"+tc.name, func(t *testing.T) {
				p := newTestPool(t, tc.nodes...)
				p.MaxAttempts = tc.maxAttempts
				err := publish(t, p)
				if (err == nil) != tc.ok {
					t.Errorf("unexpected error %v", err)
				}
			})
		}
	}
}

func TestProducerPoolRoundRobinWrap(t *testing.T) {
	p := newTestPool(t, nodeOK, nodeOK, nodeOK)
	// beyond math.MaxInt32, and about to wrap around
	for _, next := range []uint32{1 << 31, ^uint32(0)} {
		p.next = next
		if err := p.Publish("topic", []byte("body")); err != nil {
			t.Fatal(err)
		}
	}
}

func TestProducerPoolEmpty(t *testing.T) {
	if _, err := NewProducerPool(nil, nil); !errors.Is(err, errNoProducers) {
		t.Errorf("unexpected error %v", err)
	}
	p := &ProducerPool{}
	for _, err := range []error{
		p.Publish("topic", nil),
		p.DeferredPublish("topic", time.Second, nil),
		p.MultiPublish("topic", nil),
	} {
		if !errors.Is(err, errNoProducers) {
			t.Errorf("unexpected error %v", err)
		}
	}
}

func TestNewProducerPool(t *testing.T) {
	p, err := NewProducerPool([]string{"127.0.0.1:4150", "127.0.0.1:4152"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Stop()
	if len(p.Producers) != 2 || p.MaxAttempts != defaultMaxAttempts {
		t.Errorf("unexpected pool %+v", p)
	}
}

func TestProducerPoolInvalidTopic(t *testing.T) {
	p := newTestPool(t, nodeOK)
	body := []byte("body")
	for _, err := range []error{
		p.Publish("bad topic", body),
		p.DeferredPublish("bad topic", time.Second, body),
		p.MultiPublish("bad topic", [][]byte{body}),
	} {
		if !errors.Is(err, errInvalidTopic) {
			t.Errorf("unexpected error %v", err)
		}
	}
	if p.next != 0 {
		t.Error("invalid topic was sent to a producer")
	}
}

//go:build go1.25

// synctest requires synchronous timer channels, which the go.mod version would
// otherwise turn off before Go 1.27.
//go:debug asynctimerchan=0

package nsq

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// timeoutConn is a producerConn that fails to connect after a timeout.
type timeoutConn struct {
	producerConn // any other method is unexpected
	timeout      time.Duration
}

func (c *timeoutConn) SetLoggerLevel(LogLevel)                    {}
func (c *timeoutConn) SetLoggerForLevel(logger, LogLevel, string) {}
func (c *timeoutConn) Close() error                               { return nil }

func (c *timeoutConn) connect(context.Context) (*IdentifyResponse, error) {
	time.Sleep(c.timeout)
	return nil, errors.New("connect timeout")
}

// NOTE: callers that do not share the attempt block on a mutex, which stops
// the synctest clock, so a regression here shows up as a test timeout.
func TestProducerConnectSharesInFlightAttempt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const timeout = time.Second
		const publishes = 4

		config := NewConfig()
		config.Logger = nullLogger
		w, err := NewProducer("127.0.0.1:4150", config)
		if err != nil {
			t.Fatal(err)
		}
		defer w.Stop()

		dials := 0 // guarded by w.guard
		w.newConn = func() producerConn {
			dials++
			return &timeoutConn{timeout: timeout}
		}

		start := time.Now()
		errs := make([]error, publishes)
		var wg sync.WaitGroup
		for i := range errs {
			wg.Add(1)
			go func() {
				defer wg.Done()
				errs[i] = w.Publish("write_test", []byte("test"))
			}()
		}
		wg.Wait()

		if elapsed := time.Since(start); elapsed != timeout {
			t.Errorf("publishes took %s, want %s", elapsed, timeout)
		}
		if dials != 1 {
			t.Errorf("dialed %d times, want 1", dials)
		}
		for _, err := range errs {
			if err == nil || err != errs[0] {
				t.Errorf("got error %v, want the shared %v", err, errs[0])
			}
		}

		// a call made after the attempt has finished tries again
		if err := w.Publish("write_test", []byte("test")); err == nil {
			t.Error("expected publish to fail")
		}
		if dials != 2 {
			t.Errorf("dialed %d times, want 2", dials)
		}
	})
}

// slowConn is a producerConn that connects successfully after a delay.
type slowConn struct {
	timeoutConn
}

func (c *slowConn) String() string { return "slow" }

func (c *slowConn) connect(ctx context.Context) (*IdentifyResponse, error) {
	select {
	case <-time.After(c.timeout):
		return nil, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (c *slowConn) WriteCommand(*Command) error { return nil }

func TestProducerConnectContextDone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const delay = time.Second
		const patience = 100 * time.Millisecond

		config := NewConfig()
		config.Logger = nullLogger
		w, err := NewProducer("127.0.0.1:4150", config)
		if err != nil {
			t.Fatal(err)
		}
		defer w.Stop()

		dials := 0 // guarded by w.guard
		w.newConn = func() producerConn {
			dials++
			return &slowConn{timeoutConn{timeout: delay}}
		}

		start := time.Now()
		ctx, cancel := context.WithTimeout(context.Background(), patience)
		defer cancel()
		if err := w.connect(ctx); err != context.DeadlineExceeded {
			t.Errorf("got %v, want %v", err, context.DeadlineExceeded)
		}
		if elapsed := time.Since(start); elapsed != patience {
			t.Errorf("gave up after %s, want %s", elapsed, patience)
		}

		// the attempt outlives the caller that started it
		if err := w.Ping(); err != nil {
			t.Errorf("expected the attempt to succeed, got %v", err)
		}
		if elapsed := time.Since(start); elapsed != delay {
			t.Errorf("connected after %s, want %s", elapsed, delay)
		}
		if dials != 1 {
			t.Errorf("dialed %d times, want 1", dials)
		}
	})
}

// A caller that arrives after an attempt has released guard must not join it,
// as the connection it made may be gone and nothing would take the command.
func TestProducerConnectForgetsFinishedAttempt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		config := NewConfig()
		config.Logger = nullLogger
		w, err := NewProducer("127.0.0.1:4150", config)
		if err != nil {
			t.Fatal(err)
		}
		defer w.Stop()
		w.newConn = func() producerConn { return &slowConn{} }

		// stand in for an attempt that has not yet delivered its result
		release := make(chan struct{})
		defer close(release)
		w.connectGroup.DoChan("connect", func() (interface{}, error) {
			<-release
			return nil, nil
		})
		if err := w.dial(context.Background()); err != nil {
			t.Fatal(err)
		}
		w.close()
		w.onConnClose(nil)
		synctest.Wait() // router cleanup
		if state := atomic.LoadInt32(&w.state); state != StateInit {
			t.Fatalf("state is %d, want StateInit", state)
		}

		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := w.connect(ctx); err != nil {
			t.Fatalf("expected a new attempt, got %v", err)
		}
		if state := atomic.LoadInt32(&w.state); state != StateConnected {
			t.Errorf("state is %d, want StateConnected", state)
		}
	})
}

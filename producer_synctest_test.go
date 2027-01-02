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

func (c *timeoutConn) ConnectWithContext(context.Context) (*IdentifyResponse, error) {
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

func (c *slowConn) ConnectWithContext(ctx context.Context) (*IdentifyResponse, error) {
	select {
	case <-time.After(c.timeout):
		return nil, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (c *slowConn) WriteCommandWithContext(context.Context, *Command) error { return nil }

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

// replyConn is a slowConn that has nsqd accept each published message.
type replyConn struct {
	slowConn
	w *Producer
}

func (c *replyConn) WriteCommandWithContext(context.Context, *Command) error {
	go c.w.onConnResponse(nil, []byte("OK"))
	return nil
}

// dropDuringConnectConn drops its connection while connect is still returning,
// before Producer records that it is connected.
type dropDuringConnectConn struct {
	timeoutConn
	w    *Producer
	drop bool
}

func (c *dropDuringConnectConn) String() string { return "drop" }

func (c *dropDuringConnectConn) ConnectWithContext(context.Context) (*IdentifyResponse, error) {
	if c.drop {
		c.drop = false
		c.w.onConnIOError(nil, errors.New("connection reset"))
		go c.w.onConnClose(nil)
	}
	return nil, nil
}

func (c *dropDuringConnectConn) WriteCommandWithContext(context.Context, *Command) error {
	go c.w.onConnResponse(nil, []byte("OK"))
	return nil
}

// A connection can close during the handshake, before the Producer records that
// it is connected, so onConnIOError's close is a no-op. Once its router exits,
// later publishes must reconnect instead of blocking on the dead connection.
func TestProducerPublishAfterDropDuringConnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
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
			return &dropDuringConnectConn{w: w, drop: dials == 1}
		}

		first := make(chan error, 1)
		go func() { first <- w.Publish("write_test", []byte("test")) }()
		synctest.Wait()
		select {
		case <-first:
		case <-time.After(time.Minute):
			t.Fatal("first publish did not finish")
		}
		// the router can sleep before it exits, see transactionCleanup
		time.Sleep(time.Second)
		synctest.Wait()

		if state := atomic.LoadInt32(&w.state); state != StateInit {
			t.Fatalf("state is %d, want StateInit", state)
		}

		second := make(chan error, 1)
		go func() { second <- w.Publish("write_test", []byte("test")) }()
		synctest.Wait()
		select {
		case err := <-second:
			if err != nil {
				t.Errorf("publish after drop failed: %v", err)
			}
		case <-time.After(time.Minute):
			t.Fatal("publish blocked on a connection with no router")
		}
		if dials != 2 {
			t.Errorf("dialed %d times, want 2", dials)
		}
	})
}

// A connection made by a Ping can drop, and be cleaned up, before the result of
// the attempt is delivered. A Publish made then must not be handed that result,
// as there is no longer a router to take its message.
func TestProducerPublishAfterDropBeforeConnectResult(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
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
			return &replyConn{w: w}
		}

		// the attempt a Ping would make, held between dialing and delivering
		// its result
		deliver := make(chan struct{})
		ping := w.connectGroup.DoChan("connect", func() (interface{}, error) {
			err := w.dial(context.Background())
			<-deliver
			return nil, err
		})
		synctest.Wait()

		// the connection drops and the router finishes cleaning up
		w.onConnIOError(nil, errors.New("connection reset"))
		w.onConnClose(nil)
		synctest.Wait()
		if state := atomic.LoadInt32(&w.state); state != StateInit {
			t.Fatalf("state is %d, want StateInit", state)
		}

		published := make(chan error, 1)
		go func() { published <- w.Publish("write_test", []byte("test")) }()
		synctest.Wait()
		close(deliver)
		if r := <-ping; r.Err != nil {
			t.Fatalf("expected the first attempt to succeed, got %v", r.Err)
		}

		select {
		case err := <-published:
			if err != nil {
				t.Errorf("publish failed: %v", err)
			}
		case <-time.After(time.Minute):
			t.Fatal("publish is blocked with no router to take its message")
		}
		if dials != 2 {
			t.Errorf("dialed %d times, want 2", dials)
		}
	})
}

// gatedConn is a slowConn where the test controls when writes finish and when
// nsqd responds.
type gatedConn struct {
	slowConn
	gate    chan struct{} // if set, each write waits for a value
	err     error         // returned by each write
	written []string      // topics, or names of commands without one; guarded by mtx
	mtx     sync.Mutex
}

func (c *gatedConn) WriteCommandWithContext(ctx context.Context, cmd *Command) error {
	if c.gate != nil {
		select {
		case <-c.gate:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	c.mtx.Lock()
	defer c.mtx.Unlock()
	name := string(cmd.Name)
	if len(cmd.Params) > 0 {
		name = string(cmd.Params[0])
	}
	c.written = append(c.written, name)
	return c.err
}

func (c *gatedConn) topics() []string {
	c.mtx.Lock()
	defer c.mtx.Unlock()
	return append([]string(nil), c.written...)
}

func newGatedProducer(t *testing.T, conn *gatedConn) *Producer {
	config := NewConfig()
	config.Logger = nullLogger
	w, err := NewProducer("127.0.0.1:4150", config)
	if err != nil {
		t.Fatal(err)
	}
	w.newConn = func() producerConn { return conn }
	return w
}

// publish runs a publish in the background, returning the channel its result is sent on.
func publish(ctx context.Context, w *Producer, topic string) chan error {
	result := make(chan error, 1)
	go func() { result <- w.PublishWithContext(ctx, topic, []byte("test")) }()
	return result
}

// Giving up on a response must leave the connection usable, and the response
// that eventually arrives must not be attributed to a later publish.
func TestProducerContextDoneAwaitingResponse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn := &gatedConn{}
		w := newGatedProducer(t, conn)
		defer w.Stop()

		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		start := time.Now()
		if err := <-publish(ctx, w, "abandoned"); err != context.DeadlineExceeded {
			t.Fatalf("got %v, want %v", err, context.DeadlineExceeded)
		}
		if elapsed := time.Since(start); elapsed != time.Second {
			t.Errorf("gave up after %s, want %s", elapsed, time.Second)
		}

		next := publish(context.Background(), w, "next")
		synctest.Wait()

		// the response to the abandoned publish
		w.onConnResponse(nil, []byte("OK"))
		synctest.Wait()
		select {
		case err := <-next:
			t.Fatalf("finished by the response to an earlier publish: %v", err)
		default:
		}

		w.onConnError(nil, []byte("E_PUB_FAILED"))
		if err := <-next; err != (ErrProtocol{"E_PUB_FAILED"}) {
			t.Errorf("got %v", err)
		}
		if state := atomic.LoadInt32(&w.state); state != StateConnected {
			t.Errorf("state is %d, want StateConnected", state)
		}
		w.onConnClose(nil)
	})
}

// A publish abandoned before the router takes it must never be written.
func TestProducerContextDoneBeforeHandoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn := &gatedConn{gate: make(chan struct{})}
		w := newGatedProducer(t, conn)
		defer w.Stop()

		responses := make(chan *ProducerTransaction, 1)
		if err := w.PublishAsyncWithContext(context.Background(), "first", nil, responses); err != nil {
			t.Fatal(err)
		}
		synctest.Wait() // the router is now blocked writing

		ctx, cancel := context.WithCancel(context.Background())
		second := publish(ctx, w, "second")
		synctest.Wait()
		cancel()
		if err := <-second; err != context.Canceled {
			t.Errorf("got %v, want %v", err, context.Canceled)
		}

		conn.gate <- struct{}{}
		synctest.Wait()
		if got := conn.topics(); len(got) != 1 || got[0] != "first" {
			t.Errorf("wrote %q, want only first", got)
		}
		w.onConnResponse(nil, []byte("OK"))
		if r := <-responses; r.Error != nil {
			t.Error(r.Error)
		}
		w.onConnClose(nil)
	})
}

// The body belongs to the caller again once a publish returns, so it must not
// return while the router is still writing.
func TestProducerContextDoneDuringWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn := &gatedConn{gate: make(chan struct{})}
		w := newGatedProducer(t, conn)
		defer w.Stop()

		ctx, cancel := context.WithCancel(context.Background())
		result := publish(ctx, w, "topic")
		synctest.Wait()
		cancel()
		synctest.Wait()
		select {
		case err := <-result:
			t.Fatalf("returned %v during the write", err)
		default:
		}

		conn.gate <- struct{}{}
		if err := <-result; err != context.Canceled {
			t.Errorf("got %v, want %v", err, context.Canceled)
		}
		w.onConnClose(nil)
	})
}

// Cancelling after an async publish has returned has no effect on it.
func TestProducerAsyncContextCanceledAfterReturn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn := &gatedConn{gate: make(chan struct{})}
		w := newGatedProducer(t, conn)
		defer w.Stop()

		ctx, cancel := context.WithCancel(context.Background())
		responses := make(chan *ProducerTransaction, 1)
		if err := w.PublishAsyncWithContext(ctx, "topic", nil, responses); err != nil {
			t.Fatal(err)
		}
		cancel()
		conn.gate <- struct{}{}
		synctest.Wait()
		w.onConnResponse(nil, []byte("OK"))
		if r := <-responses; r.Error != nil {
			t.Error(r.Error)
		}
		w.onConnClose(nil)
	})
}

// Giving up on a Ping must not disturb the write it is waiting on, or the
// publishes sharing the connection.
func TestProducerPingContextDone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn := &gatedConn{gate: make(chan struct{})}
		w := newGatedProducer(t, conn)
		defer w.Stop()

		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		start := time.Now()
		if err := w.PingWithContext(ctx); err != context.DeadlineExceeded {
			t.Errorf("got %v, want %v", err, context.DeadlineExceeded)
		}
		if elapsed := time.Since(start); elapsed != time.Second {
			t.Errorf("gave up after %s, want %s", elapsed, time.Second)
		}

		next := publish(context.Background(), w, "topic")
		conn.gate <- struct{}{}
		synctest.Wait()
		// a NOP has no response, so this one belongs to the publish
		w.onConnResponse(nil, []byte("OK"))
		if err := <-next; err != nil {
			t.Error(err)
		}
		w.onConnClose(nil)
	})
}

func TestProducerPingWriteError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn := &gatedConn{err: errors.New("write failed")}
		w := newGatedProducer(t, conn)
		defer w.Stop()

		if err := w.PingWithContext(context.Background()); err != conn.err {
			t.Errorf("got %v, want %v", err, conn.err)
		}
		w.onConnClose(nil)
	})
}

// The router blocks while delivering a completion to a doneChan that is not yet
// being received from. A Ping must not depend on it, as the caller may only
// receive once the Ping returns.
func TestProducerPingDuringBlockedCompletion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newGatedProducer(t, &gatedConn{})
		defer w.Stop()

		done := make(chan *ProducerTransaction)
		if err := w.PublishAsyncWithContext(context.Background(), "topic", nil, done); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		w.onConnResponse(nil, []byte("OK"))
		synctest.Wait()

		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := w.PingWithContext(ctx); err != nil {
			t.Error(err)
		}
		<-done
		w.onConnClose(nil)
	})
}

// A publish can wait indefinitely for its response, so it must not keep the
// message body alive once written.
func TestProducerReleasesWrittenCommand(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newGatedProducer(t, &gatedConn{})
		defer w.Stop()

		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := <-publish(ctx, w, "topic"); err != context.DeadlineExceeded {
			t.Fatalf("got %v, want %v", err, context.DeadlineExceeded)
		}
		synctest.Wait()
		if n := len(w.transactions); n != 1 {
			t.Fatalf("%d transactions queued, want 1", n)
		}
		if w.transactions[0].cmd != nil {
			t.Error("command is still referenced")
		}
		w.onConnClose(nil)
	})
}

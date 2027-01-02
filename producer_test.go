package nsq

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"log"
	"log/slog"
	"net"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type ConsumerHandler struct {
	t              *testing.T
	q              *Consumer
	messagesGood   int
	messagesFailed int
}

func (h *ConsumerHandler) LogFailedMessage(message *Message) {
	h.messagesFailed++
	h.q.Stop()
}

func (h *ConsumerHandler) HandleMessage(message *Message) error {
	msg := string(message.Body)
	if msg == "bad_test_case" {
		return errors.New("fail this message")
	}
	if msg != "multipublish_test_case" && msg != "publish_test_case" {
		h.t.Error("message 'action' was not correct:", msg)
	}
	h.messagesGood++
	return nil
}

func TestProducerConnection(t *testing.T) {
	config := NewConfig()
	laddr := "127.0.0.1"

	config.LocalAddr, _ = net.ResolveTCPAddr("tcp", laddr+":0")

	config.Logger = nullLogger
	w, _ := NewProducer("127.0.0.1:4150", config)

	err := w.Publish("write_test", []byte("test"))
	if err != nil {
		t.Fatalf("should lazily connect - %s", err)
	}

	w.Stop()

	err = w.Publish("write_test", []byte("fail test"))
	if err != ErrStopped {
		t.Fatalf("should not be able to write after Stop()")
	}
}

// Stop must wait for an in-flight connect attempt, and then close the
// connection it established.
func TestProducerStopDuringConnect(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	identifying := make(chan struct{})
	reply := make(chan struct{})
	closed := make(chan struct{})
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		conn.Read(make([]byte, 4)) // magic
		close(identifying)
		<-reply
		binary.Write(conn, binary.BigEndian, []int32{6, FrameTypeResponse})
		conn.Write([]byte("OK"))
		io.Copy(io.Discard, conn)
		close(closed)
	}()

	config := NewConfig()
	config.Logger = nullLogger
	w, err := NewProducer(ln.Addr().String(), config)
	if err != nil {
		t.Fatal(err)
	}

	pinged := make(chan struct{})
	go func() {
		defer close(pinged)
		w.Ping()
	}()
	<-identifying

	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		w.Stop()
	}()

	select {
	case <-stopped:
		t.Fatal("Stop returned while a connect attempt was in flight")
	case <-time.After(100 * time.Millisecond):
	}
	close(reply)

	for _, ch := range []chan struct{}{stopped, pinged, closed} {
		select {
		case <-ch:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for the producer to shut down")
		}
	}
}

// An nsqd that accepts connections but never responds must not hold up a
// connect attempt for ReadTimeout.
func TestProducerConnectIsBounded(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	config := NewConfig()
	config.Logger = nullLogger
	config.DialTimeout = 100 * time.Millisecond
	config.WriteTimeout = 100 * time.Millisecond
	w, err := NewProducer(ln.Addr().String(), config)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Stop()

	start := time.Now()
	err = w.Publish("write_test", []byte("test"))
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v, want %v", err, context.DeadlineExceeded)
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("connect took %s", elapsed)
	}
}

// a publish without a response has to fail, and the Producer reconnects
func TestProducerConnectionLost(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	var connections int32
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			atomic.AddInt32(&connections, 1)
			r := bufio.NewReader(conn)
			r.ReadString('\n') // IDENTIFY
			conn.Write(framedResponse(FrameTypeResponse, []byte("OK")))
			r.ReadString('\n') // PUB
			conn.Close()
		}
	}()

	config := NewConfig()
	config.Logger = nullLogger
	w, err := NewProducer(ln.Addr().String(), config)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Stop()
	waitFor(t, "it connects again", func() bool {
		if err := w.Publish("topic", []byte("x")); err == nil {
			t.Fatal("Publish succeeded without an answer")
		}
		return atomic.LoadInt32(&connections) == 3
	})
}

func TestProducerPing(t *testing.T) {
	log.SetOutput(io.Discard)
	defer log.SetOutput(os.Stdout)

	config := NewConfig()
	config.Logger = nullLogger
	w, _ := NewProducer("127.0.0.1:4150", config)

	err := w.Ping()

	if err != nil {
		t.Fatalf("should connect on ping")
	}

	w.Stop()

	err = w.Ping()
	if err != ErrStopped {
		t.Fatalf("should not be able to ping after Stop()")
	}
}

func TestProducerPublish(t *testing.T) {
	topicName := "publish" + strconv.Itoa(int(time.Now().Unix()))
	msgCount := 10

	config := NewConfig()
	config.Logger = nullLogger
	w, _ := NewProducer("127.0.0.1:4150", config)
	defer w.Stop()

	for i := 0; i < msgCount; i++ {
		err := w.Publish(topicName, []byte("publish_test_case"))
		if err != nil {
			t.Fatalf("error %s", err)
		}
	}

	err := w.Publish(topicName, []byte("bad_test_case"))
	if err != nil {
		t.Fatalf("error %s", err)
	}

	readMessages(topicName, t, msgCount)
}

func TestProducerMultiPublish(t *testing.T) {
	topicName := "multi_publish" + strconv.Itoa(int(time.Now().Unix()))
	msgCount := 10

	config := NewConfig()
	config.Logger = nullLogger
	w, _ := NewProducer("127.0.0.1:4150", config)
	defer w.Stop()

	var testData [][]byte
	for i := 0; i < msgCount; i++ {
		testData = append(testData, []byte("multipublish_test_case"))
	}

	err := w.MultiPublish(topicName, testData)
	if err != nil {
		t.Fatalf("error %s", err)
	}

	err = w.Publish(topicName, []byte("bad_test_case"))
	if err != nil {
		t.Fatalf("error %s", err)
	}

	readMessages(topicName, t, msgCount)
}

func TestProducerPublishAsync(t *testing.T) {
	topicName := "async_publish" + strconv.Itoa(int(time.Now().Unix()))
	msgCount := 10

	config := NewConfig()
	config.Logger = nullLogger
	w, _ := NewProducer("127.0.0.1:4150", config)
	defer w.Stop()

	responseChan := make(chan *ProducerTransaction, msgCount)
	for i := 0; i < msgCount; i++ {
		err := w.PublishAsync(topicName, []byte("publish_test_case"), responseChan, "test")
		if err != nil {
			t.Fatal(err.Error())
		}
	}

	for i := 0; i < msgCount; i++ {
		trans := <-responseChan
		if trans.Error != nil {
			t.Fatal(trans.Error.Error())
		}
		if trans.Args[0].(string) != "test" {
			t.Fatalf(`proxied arg "%s" != "test"`, trans.Args[0].(string))
		}
	}

	err := w.Publish(topicName, []byte("bad_test_case"))
	if err != nil {
		t.Fatalf("error %s", err)
	}

	readMessages(topicName, t, msgCount)
}

func TestProducerMultiPublishAsync(t *testing.T) {
	topicName := "multi_publish" + strconv.Itoa(int(time.Now().Unix()))
	msgCount := 10

	config := NewConfig()
	config.Logger = nullLogger
	w, _ := NewProducer("127.0.0.1:4150", config)
	defer w.Stop()

	var testData [][]byte
	for i := 0; i < msgCount; i++ {
		testData = append(testData, []byte("multipublish_test_case"))
	}

	responseChan := make(chan *ProducerTransaction)
	err := w.MultiPublishAsync(topicName, testData, responseChan, "test0", 1)
	if err != nil {
		t.Fatal(err.Error())
	}

	trans := <-responseChan
	if trans.Error != nil {
		t.Fatal(trans.Error.Error())
	}
	if trans.Args[0].(string) != "test0" {
		t.Fatalf(`proxied arg "%s" != "test0"`, trans.Args[0].(string))
	}
	if trans.Args[1].(int) != 1 {
		t.Fatalf(`proxied arg %d != 1`, trans.Args[1].(int))
	}

	err = w.Publish(topicName, []byte("bad_test_case"))
	if err != nil {
		t.Fatalf("error %s", err)
	}

	readMessages(topicName, t, msgCount)
}

func TestProducerHeartbeat(t *testing.T) {
	topicName := "heartbeat" + strconv.Itoa(int(time.Now().Unix()))

	config := NewConfig()
	config.HeartbeatInterval = 100 * time.Millisecond
	config.Logger = nullLogger
	w, _ := NewProducer("127.0.0.1:4150", config)
	defer w.Stop()

	err := w.Publish(topicName, []byte("publish_test_case"))
	if err == nil {
		t.Fatalf("error should not be nil")
	}
	if identifyError, ok := err.(ErrIdentify); !ok ||
		identifyError.Reason != "E_BAD_BODY IDENTIFY heartbeat interval (100) is invalid" {
		t.Fatalf("wrong error - %s", err)
	}

	config = NewConfig()
	config.HeartbeatInterval = 1000 * time.Millisecond
	config.Logger = nullLogger
	w, _ = NewProducer("127.0.0.1:4150", config)
	defer w.Stop()

	err = w.Publish(topicName, []byte("publish_test_case"))
	if err != nil {
		t.Fatal(err.Error())
	}

	time.Sleep(1100 * time.Millisecond)

	msgCount := 10
	for i := 0; i < msgCount; i++ {
		err := w.Publish(topicName, []byte("publish_test_case"))
		if err != nil {
			t.Fatalf("error %s", err)
		}
	}

	err = w.Publish(topicName, []byte("bad_test_case"))
	if err != nil {
		t.Fatalf("error %s", err)
	}

	readMessages(topicName, t, msgCount+1)
}

func TestProducerHTTPConnectionFails(t *testing.T) {
	config := NewConfig()
	laddr := "127.0.0.1"

	config.LocalAddr, _ = net.ResolveTCPAddr("tcp", laddr+":0")
	config.MaxMsgSize = 1048576

	config.Logger = nullLogger
	w, _ := NewProducer("127.0.0.1:4151", config)

	err := w.Publish("write_test", []byte("test"))
	if err == nil {
		t.Fatal("should fail connecting to HTTP endpoint", err)
	}

	if !strings.Contains(err.Error(), "unexpected HTTP response") {
		t.Fatalf("should detect unexpected HTTP response, but got err: %s", err)
	}

	w.Stop()
}

func readMessages(topicName string, t *testing.T, msgCount int) {
	config := NewConfig()
	config.DefaultRequeueDelay = 0
	config.MaxBackoffDuration = 50 * time.Millisecond
	config.Logger = nullLogger
	q, _ := NewConsumer(topicName, "ch", config)

	h := &ConsumerHandler{
		t: t,
		q: q,
	}
	q.AddHandler(h)

	err := q.ConnectToNSQD("127.0.0.1:4150")
	if err != nil {
		t.Fatal(err.Error())
	}
	<-q.StopChan

	if h.messagesGood != msgCount {
		t.Fatalf("end of test. should have handled a diff number of messages %d != %d", h.messagesGood, msgCount)
	}

	if h.messagesFailed != 1 {
		t.Fatal("failed message not done")
	}
}

type mockProducerConn struct {
	delegate ConnDelegate
	closeCh  chan struct{}
	pubCh    chan struct{}
	pubErr   string // if set, publishes receive this error response
}

func newMockProducerConn(delegate ConnDelegate) producerConn {
	m := &mockProducerConn{
		delegate: delegate,
		closeCh:  make(chan struct{}),
		pubCh:    make(chan struct{}, 4),
	}
	go m.router()
	return m
}

func (m *mockProducerConn) String() string {
	return "127.0.0.1:0"
}

func (m *mockProducerConn) SetLogger(logger logger, level LogLevel, prefix string) {}

func (m *mockProducerConn) SetLoggerLevel(lvl LogLevel) {}

func (m *mockProducerConn) SetLoggerForLevel(logger logger, level LogLevel, format string) {}

func (m *mockProducerConn) ConnectWithContext(context.Context) (*IdentifyResponse, error) {
	return &IdentifyResponse{}, nil
}

func (m *mockProducerConn) Close() error {
	close(m.closeCh)
	return nil
}

func (m *mockProducerConn) WriteCommandWithContext(_ context.Context, cmd *Command) error {
	if bytes.Equal(cmd.Name, []byte("PUB")) || bytes.Equal(cmd.Name, []byte("DPUB")) ||
		bytes.Equal(cmd.Name, []byte("MPUB")) {
		m.pubCh <- struct{}{}
	}
	return nil
}

func (m *mockProducerConn) router() {
	for {
		select {
		case <-m.closeCh:
			goto exit
		case <-m.pubCh:
			if m.pubErr != "" {
				m.delegate.OnError(nil, []byte(m.pubErr))
				continue
			}
			m.delegate.OnResponse(nil, framedResponse(FrameTypeResponse, []byte("OK")))
		}
	}
exit:
}

func BenchmarkProducer(b *testing.B) {
	b.StopTimer()
	body := make([]byte, 512)

	config := NewConfig()
	p, _ := NewProducer("127.0.0.1:0", config)

	p.conn = newMockProducerConn(&producerConnDelegate{p})
	atomic.StoreInt32(&p.state, StateConnected)
	p.closeChan = make(chan int)
	go p.router()

	startCh := make(chan struct{})
	var wg sync.WaitGroup
	parallel := runtime.GOMAXPROCS(0)

	for j := 0; j < parallel; j++ {
		wg.Add(1)
		go func() {
			<-startCh
			for i := 0; i < b.N/parallel; i++ {
				p.Publish("test", body)
			}
			wg.Done()
		}()
	}

	b.StartTimer()
	close(startCh)
	wg.Wait()
}

// droppedConn connects and is closed by nsqd, before or after the Producer
// knows that it's connected
type droppedConn struct {
	producerConn // other methods panic
	w            *Producer
	early        bool
}

func (c *droppedConn) String() string { return "dropped" }

func (c *droppedConn) SetLoggerLevel(LogLevel) {}

func (c *droppedConn) SetLoggerForLevel(logger, LogLevel, string) {}

func (c *droppedConn) ConnectWithContext(context.Context) (*IdentifyResponse, error) {
	if c.early {
		// this is what readLoop does, it's already running
		c.w.onConnIOError(nil, io.EOF)
		go c.w.onConnClose(nil)
	}
	return nil, nil
}

func (c *droppedConn) WriteCommandWithContext(context.Context, *Command) error { return io.EOF }

func (c *droppedConn) Close() error {
	if !c.early {
		go c.w.onConnClose(nil)
	}
	return nil
}

func newDroppedProducer(t *testing.T, early bool) (*Producer, *int32) {
	config := NewConfig()
	// logging takes a lock, which hides races
	config.Logger = slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError + 1}))
	w, err := NewProducer("127.0.0.1:0", config)
	if err != nil {
		t.Fatal(err)
	}
	dials := new(int32)
	w.newConn = func() producerConn {
		atomic.AddInt32(dials, 1)
		return &droppedConn{w: w, early: early}
	}
	t.Cleanup(w.Stop)
	return w, dials
}

// publishUntil publishes until there were that many connections
func publishUntil(t *testing.T, w *Producer, dials *int32, want int32) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for atomic.LoadInt32(dials) < want {
			if err := w.Publish("topic", []byte("x")); err == ErrStopped {
				return
			}
		}
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatalf("Publish hangs after %d connections", atomic.LoadInt32(dials))
	}
}

// nsqd closes the connection before the Producer knows that it is connected
func TestProducerDroppedWhileConnecting(t *testing.T) {
	w, dials := newDroppedProducer(t, true)
	publishUntil(t, w, dials, 3)
}

// the old router still used w.conn when it was replaced (only -race catches
// it)
func TestProducerReconnectRace(t *testing.T) {
	w, dials := newDroppedProducer(t, false)
	publishUntil(t, w, dials, 100)
}

// a response during Stop was never read, and the connection never closed
func TestProducerStopClosesConnection(t *testing.T) {
	const publishes = 3
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	var open, answered int32
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			atomic.AddInt32(&open, 1)
			go func() {
				defer atomic.AddInt32(&open, -1)
				defer conn.Close()
				ok := framedResponse(FrameTypeResponse, []byte("OK"))
				r := bufio.NewReader(conn)
				r.Discard(4) // magic
				for i := 0; i <= publishes; i++ {
					if _, err := r.ReadString('\n'); err != nil {
						return
					}
					var size uint32
					binary.Read(r, binary.BigEndian, &size)
					io.CopyN(io.Discard, r, int64(size))
					if i == 0 { // IDENTIFY
						conn.Write(ok)
					}
				}
				// not earlier, the first one blocks the router
				conn.Write(bytes.Repeat(ok, publishes))
				atomic.AddInt32(&answered, 1)
				r.ReadByte()
			}()
		}
	}()

	for i := int32(1); i <= 20; i++ { // depends on what select picks
		config := NewConfig()
		config.Logger = nullLogger
		w, err := NewProducer(ln.Addr().String(), config)
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan *ProducerTransaction)
		for j := 0; j < publishes; j++ {
			if err := w.PublishAsync("topic", []byte("x"), done); err != nil {
				t.Fatal(err)
			}
		}
		waitFor(t, "nsqd answers", func() bool { return atomic.LoadInt32(&answered) == i })
		go func() {
			<-w.exitChan // only then take the results
			for j := 0; j < publishes; j++ {
				<-done
			}
		}()
		w.Stop()
	}
	waitFor(t, "nsqd has no connection", func() bool { return atomic.LoadInt32(&open) == 0 })
}

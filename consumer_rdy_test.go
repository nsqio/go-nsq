package nsq

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// rdyNSQD is a mock nsqd that respects RDY, for any number of connections
type rdyNSQD struct {
	net.Listener

	identify chan struct{} // responds to IDENTIFY when closed
	messages int32         // number left to send
	rdy      int64         // last RDY received
	closing  int32         // received CLS
	maxRdy   int           // for the IDENTIFY response, if not 0
	open     int32         // connections
	received int32         // number of times RDY went from 0 to 1 or more

	mtx      sync.Mutex
	commands []string
	conns    []net.Conn
}

func newRDYNSQD(t *testing.T, messages int) *rdyNSQD {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	n := &rdyNSQD{Listener: l, identify: make(chan struct{}), messages: int32(messages)}
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			n.mtx.Lock()
			n.conns = append(n.conns, conn)
			n.mtx.Unlock()
			go n.serve(conn)
		}
	}()
	return n
}

func (n *rdyNSQD) serve(conn net.Conn) {
	defer conn.Close()
	atomic.AddInt32(&n.open, 1)
	defer atomic.AddInt32(&n.open, -1)
	inFlight := int64(0)
	r := bufio.NewReader(conn)
	r.Discard(4) // magic
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return
		}
		name, params, _ := strings.Cut(strings.TrimSuffix(line, "\n"), " ")
		n.mtx.Lock()
		n.commands = append(n.commands, strings.TrimSuffix(line, "\n"))
		n.mtx.Unlock()
		switch name {
		case "IDENTIFY":
			var size uint32
			binary.Read(r, binary.BigEndian, &size)
			io.CopyN(io.Discard, r, int64(size))
			<-n.identify
			answer := "OK"
			if n.maxRdy > 0 {
				answer = fmt.Sprintf(`{"max_rdy_count": %d}`, n.maxRdy)
			}
			conn.Write(framedResponse(FrameTypeResponse, []byte(answer)))
		case "SUB":
			conn.Write(framedResponse(FrameTypeResponse, []byte("OK")))
		case "RDY":
			var count int64
			for _, d := range params {
				count = count*10 + int64(d-'0')
			}
			if atomic.SwapInt64(&n.rdy, count) == 0 && count > 0 {
				atomic.AddInt32(&n.received, 1)
			}
		case "FIN", "REQ":
			inFlight--
		case "CLS":
			atomic.StoreInt32(&n.closing, 1)
			atomic.StoreInt64(&n.rdy, 0)
			conn.Write(framedResponse(FrameTypeResponse, []byte("CLOSE_WAIT")))
		}
		for inFlight < atomic.LoadInt64(&n.rdy) && atomic.AddInt32(&n.messages, -1) >= 0 {
			inFlight++
			msg := NewMessage(MessageID{'m'}, []byte("x"))
			msg.Attempts = 1
			conn.Write(framedResponse(FrameTypeMessage, frameMessage(msg)))
		}
	}
}

// closeConns closes all connections, as if nsqd crashed
func (n *rdyNSQD) closeConns() {
	n.mtx.Lock()
	defer n.mtx.Unlock()
	for _, conn := range n.conns {
		conn.Close()
	}
}

func (n *rdyNSQD) addr() string { return n.Addr().String() }

// newRDYConsumer returns a Consumer that is connected to nsqds
func newRDYConsumer(t *testing.T, config *Config, handler Handler, nsqds ...*rdyNSQD) *Consumer {
	if config.Logger == nil {
		config.Logger = nullLogger
	}
	q, err := NewConsumer("rdy", "ch", config)
	if err != nil {
		t.Fatal(err)
	}
	q.AddConcurrentHandlers(handler, 5)
	for _, n := range nsqds {
		close(n.identify)
		if err := q.ConnectToNSQD(n.addr()); err != nil {
			t.Fatal(err)
		}
	}
	return q
}

func stopConsumer(t *testing.T, q *Consumer) {
	t.Helper()
	q.Stop()
	select {
	case <-q.StopChan:
	case <-time.After(5 * time.Second):
		t.Fatal("consumer did not stop")
	}
}

// waitFor waits until done returns true
func waitFor(t *testing.T, what string, done func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !done(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("never happened: %s", what)
		}
	}
}

// logHook calls a function for each log message, before the caller continues
type logHook struct {
	slog.Handler
	hook func(string)
}

func (h logHook) Handle(_ context.Context, r slog.Record) error { h.hook(r.Message); return nil }
func (h logHook) WithAttrs([]slog.Attr) slog.Handler            { return h }

// whileConnecting returns a config that calls hook once in ConnectToNSQD, when
// it's connected but the Consumer doesn't use the connection yet. logged is
// closed once that text is logged.
func whileConnecting(n *rdyNSQD, text string, hook func(logged chan struct{})) *Config {
	// this is logged at just the right time, when max RDY is less than
	// max-in-flight
	n.maxRdy = 1
	config := NewConfig()
	config.MaxInFlight = 10
	logged := make(chan struct{})
	var once, onceLogged sync.Once
	config.Logger = slog.New(logHook{nullLogger.Handler(), func(msg string) {
		if strings.HasPrefix(msg, "max RDY count less") {
			once.Do(func() { hook(logged) })
		}
		if text != "" && strings.HasPrefix(msg, text) {
			onceLogged.Do(func() { close(logged) })
		}
	}})
	return config
}

// eventually waits until the nsqds have these RDY counts, in any order
func eventually(t *testing.T, want []int64, nsqds ...*rdyNSQD) {
	t.Helper()
	var got []int64
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		got = got[:0]
		for _, n := range nsqds {
			got = append(got, atomic.LoadInt64(&n.rdy))
		}
		slices.Sort(got)
		if slices.Equal(got, want) {
			return
		}
	}
	t.Fatalf("nsqds have RDY %v, want %v", got, want)
}

var succeed = HandlerFunc(func(*Message) error { return nil })

// #326: connecting after Stop panicked with "send on closed channel"
func TestConsumerStopWhileConnecting(t *testing.T) {
	n := newRDYNSQD(t, 1)
	q := newRDYConsumer(t, NewConfig(), succeed)
	connected := make(chan error)
	go func() { connected <- q.ConnectToNSQD(n.addr()) }()
	for {
		n.mtx.Lock()
		waiting := slices.Contains(n.commands, "IDENTIFY")
		n.mtx.Unlock()
		if waiting {
			break
		}
		time.Sleep(time.Millisecond)
	}

	stopConsumer(t, q)
	// this doesn't wait for a response from nsqd
	select {
	case err := <-connected:
		if err == nil {
			t.Fatal("connected after Stop")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("still connecting after Stop")
	}
	close(n.identify)
	if q.Stats().Connections != 0 || atomic.LoadInt64(&n.rdy) != 0 {
		t.Fatal("the connection was used after Stop")
	}
}

// Stop at any point while reconnecting
func TestConsumerStopWhileReconnecting(t *testing.T) {
	for i := 0; i < 20; i++ {
		i := i
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			t.Parallel()
			config := NewConfig()
			config.LookupdPollInterval = 10 * time.Millisecond
			n := newRDYNSQD(t, 1)
			q := newRDYConsumer(t, config, succeed, n)
			q.conns()[0].conn.Close()
			time.Sleep(time.Duration(100+i) * time.Millisecond)
			stopConsumer(t, q)
		})
	}
}

// a new connection that isn't used yet has to be closed
func TestConsumerConnectAbandoned(t *testing.T) {
	for name, abandon := range map[string]func(*Consumer, string){
		"stop":       func(q *Consumer, _ string) { q.Stop() },
		"disconnect": func(q *Consumer, addr string) { q.DisconnectFromNSQD(addr) },
	} {
		t.Run(name, func(t *testing.T) {
			var q *Consumer
			n := newRDYNSQD(t, 1)
			close(n.identify)
			config := whileConnecting(n, "", func(chan struct{}) { abandon(q, n.addr()) })
			q = newRDYConsumer(t, config, succeed)
			if err := q.ConnectToNSQD(n.addr()); !errors.Is(err, context.Canceled) {
				t.Fatalf("got %v, want %v", err, context.Canceled)
			}
			waitFor(t, "nsqd has no connection", func() bool { return atomic.LoadInt32(&n.open) == 0 })
			if atomic.LoadInt32(&n.received) != 0 || q.Stats().Connections != 0 {
				t.Fatal("the connection was used")
			}
			stopConsumer(t, q)
		})
	}
}

// this was a data race, before nsqd responded to IDENTIFY
func TestConsumerDisconnectWhileConnecting(t *testing.T) {
	n := newRDYNSQD(t, 0)
	q := newRDYConsumer(t, NewConfig(), succeed)
	defer stopConsumer(t, q)
	connected := make(chan error)
	go func() { connected <- q.ConnectToNSQD(n.addr()) }()
	waitFor(t, "disconnect", func() bool { return q.DisconnectFromNSQD(n.addr()) == nil })
	select {
	case err := <-connected:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("got %v, want %v", err, context.Canceled)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("still connecting after DisconnectFromNSQD")
	}
	close(n.identify)
}

// a connection that fails before the Consumer uses it isn't an error,
// otherwise we'd have two reconnect loops
func TestConsumerFailsWhileConnecting(t *testing.T) {
	var q *Consumer
	n := newRDYNSQD(t, 0)
	close(n.identify)
	config := whileConnecting(n, "beginning close", func(logged chan struct{}) {
		n.closeConns()
		<-logged
	})
	config.LookupdPollInterval = 10 * time.Millisecond
	q = newRDYConsumer(t, config, succeed)
	defer stopConsumer(t, q)
	if err := q.ConnectToNSQD(n.addr()); err != nil {
		t.Fatal(err)
	}
	if got := q.Stats().Connections; got != 0 {
		t.Fatalf("got %d connections, want 0", got)
	}
	eventually(t, []int64{1}, n)
}

// each closed connection used to start another reconnect loop
func TestConsumerOneReconnectLoop(t *testing.T) {
	// not a multiple of the 100ms that closing takes, loops that run at the
	// same time would hide each other
	const interval = 70 * time.Millisecond
	n := newRDYNSQD(t, 0)
	close(n.identify)
	config := NewConfig()
	config.LookupdPollInterval = interval
	config.MaxInFlight = 10
	n.maxRdy = 1 // for the first message below
	var up int32
	closing := make(chan struct{}, 1000)
	config.Logger = slog.New(logHook{nullLogger.Handler(), func(msg string) {
		switch {
		case msg == "beginning close":
			closing <- struct{}{}
		case strings.HasPrefix(msg, "max RDY count less") && atomic.LoadInt32(&up) == 0:
			// late enough for SUB to fail, which only happens if connections
			// are reset
			n.mtx.Lock()
			for _, conn := range n.conns {
				conn.(*net.TCPConn).SetLinger(0)
			}
			n.mtx.Unlock()
			n.closeConns()
			<-closing
		}
	}})
	q := newRDYConsumer(t, config, succeed)
	defer stopConsumer(t, q)
	start := time.Now()
	if err := q.ConnectToNSQD(n.addr()); err == nil {
		t.Fatal("SUB did not fail")
	}
	time.Sleep(15 * interval)
	n.mtx.Lock()
	attempts := len(n.conns)
	n.mtx.Unlock()
	// each attempt waits for the interval first
	if most := 1 + int(time.Since(start)/interval); attempts < 3 || attempts > most {
		t.Fatalf("got %d attempts, want 3 to %d", attempts, most)
	}
	atomic.StoreInt32(&up, 1)
	eventually(t, []int64{1}, n)
	waitFor(t, "the loop ends", func() bool {
		q.mtx.RLock()
		defer q.mtx.RUnlock()
		return len(q.reconnecting) == 0
	})
}

// closing an old connection must not remove a new one to the same nsqd
func TestConsumerOldConnectionCloses(t *testing.T) {
	n := newRDYNSQD(t, 0)
	close(n.identify)
	config := whileConnecting(n, "beginning close", func(logged chan struct{}) {
		n.closeConns()
		<-logged // the rest takes 100ms
	})
	var closed int32
	hook := config.Logger.Handler().(logHook).hook
	config.Logger = slog.New(logHook{nullLogger.Handler(), func(msg string) {
		hook(msg)
		if msg == "connections left alive" {
			atomic.StoreInt32(&closed, 1)
		}
	}})
	q := newRDYConsumer(t, config, succeed)
	defer stopConsumer(t, q)
	for i := 0; i < 2; i++ {
		if err := q.ConnectToNSQD(n.addr()); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, "the old one closes", func() bool { return atomic.LoadInt32(&closed) == 1 })
	if got := q.Stats().Connections; got != 1 {
		t.Fatalf("got %d connections, want 1", got)
	}
}

// #378, #390
func TestConsumerMaxInFlightRemainder(t *testing.T) {
	var nsqds []*rdyNSQD
	for i := 0; i < 6; i++ {
		nsqds = append(nsqds, newRDYNSQD(t, 0))
	}
	q := newRDYConsumer(t, NewConfig(), succeed, nsqds...)
	defer stopConsumer(t, q)

	for _, tc := range []struct {
		maxInFlight int
		want        []int64
	}{
		{9, []int64{1, 1, 1, 2, 2, 2}},
		{11, []int64{1, 2, 2, 2, 2, 2}},
		{12, []int64{2, 2, 2, 2, 2, 2}},
		{7, []int64{1, 1, 1, 1, 1, 2}},
		{6, []int64{1, 1, 1, 1, 1, 1}},
		{0, []int64{0, 0, 0, 0, 0, 0}},
		{4, []int64{0, 0, 1, 1, 1, 1}},
		{13, []int64{2, 2, 2, 2, 2, 3}},
	} {
		q.ChangeMaxInFlight(tc.maxInFlight)
		eventually(t, tc.want, nsqds...)
	}
}

// lowering max-in-flight was ignored when all of it was in use
func TestConsumerLowerMaxInFlight(t *testing.T) {
	config := NewConfig()
	config.MaxInFlight = 10
	nsqds := []*rdyNSQD{newRDYNSQD(t, 0), newRDYNSQD(t, 0)}
	q := newRDYConsumer(t, config, succeed, nsqds...)
	defer stopConsumer(t, q)
	eventually(t, []int64{5, 5}, nsqds...)
	q.ChangeMaxInFlight(2)
	eventually(t, []int64{1, 1}, nsqds...)
}

func TestConsumerPauseWhileTesting(t *testing.T) {
	config := NewConfig()
	config.BackoffMultiplier = time.Millisecond
	config.MaxInFlight = 5
	n := newRDYNSQD(t, 1)
	fail := HandlerFunc(func(*Message) error { return io.ErrUnexpectedEOF })
	q := newRDYConsumer(t, config, fail, n)
	defer stopConsumer(t, q)
	// there isn't another message, so we stay in the test
	eventually(t, []int64{1}, n)
	q.ChangeMaxInFlight(0)
	eventually(t, []int64{0}, n)
	q.ChangeMaxInFlight(5)
	eventually(t, []int64{1}, n)
}

func TestConsumerClosingGivesUpRDY(t *testing.T) {
	config := NewConfig()
	config.MaxInFlight = 10
	busy, other := newRDYNSQD(t, 1), newRDYNSQD(t, 0)
	started, finish := make(chan struct{}), make(chan struct{})
	block := HandlerFunc(func(*Message) error {
		close(started)
		<-finish
		return nil
	})
	q := newRDYConsumer(t, config, block, busy, other)
	<-started
	eventually(t, []int64{5, 5}, busy, other)
	if err := q.DisconnectFromNSQD(busy.addr()); err != nil {
		t.Fatal(err)
	}
	// even though the handler still has a message from the other connection
	eventually(t, []int64{10}, other)
	close(finish)
	stopConsumer(t, q)
}

// an nsqd that doesn't read must not hold up RDY for the others
func TestConsumerRDYDoesNotBlock(t *testing.T) {
	stuck, other := newRDYNSQD(t, 0), newRDYNSQD(t, 0)
	q := newRDYConsumer(t, NewConfig(), succeed, stuck, other)
	defer stopConsumer(t, q)
	q.mtx.RLock()
	c := q.connections[stuck.addr()]
	q.mtx.RUnlock()

	c.writeSem <- struct{}{} // simulate a slow write
	q.ChangeMaxInFlight(20)
	eventually(t, []int64{10}, other)
	<-c.writeSem
	eventually(t, []int64{10, 10}, stuck, other)
}

func TestConsumerDuplicateConnect(t *testing.T) {
	n := newRDYNSQD(t, 0)
	q := newRDYConsumer(t, NewConfig(), succeed, n)
	defer stopConsumer(t, q)
	if err := q.ConnectToNSQD(n.addr()); err != ErrAlreadyConnected {
		t.Fatalf("got %v, want %v", err, ErrAlreadyConnected)
	}
	q.ChangeMaxInFlight(7)
	eventually(t, []int64{7}, n)
	if got := q.Stats().Connections; got != 1 {
		t.Fatalf("got %d connections, want 1", got)
	}
}

func TestConsumerMaxRdyOfNSQD(t *testing.T) {
	small, other := newRDYNSQD(t, 0), newRDYNSQD(t, 0)
	small.maxRdy = 2
	config := NewConfig()
	config.MaxInFlight = 10
	q := newRDYConsumer(t, config, succeed, small, other)
	defer stopConsumer(t, q)
	eventually(t, []int64{2, 8}, small, other)
}

func TestConsumerBrokenGivesUpRDY(t *testing.T) {
	config := NewConfig()
	config.MaxInFlight = 10
	broken, other := newRDYNSQD(t, 1), newRDYNSQD(t, 0)
	started, finish := make(chan struct{}), make(chan struct{})
	block := HandlerFunc(func(*Message) error {
		close(started)
		<-finish
		return nil
	})
	q := newRDYConsumer(t, config, block, broken, other)
	<-started
	eventually(t, []int64{5, 5}, broken, other)
	broken.closeConns()
	// the handler still has a message from it
	eventually(t, []int64{10}, other)
	close(finish)
	stopConsumer(t, q)
}

func TestConsumerTakesTurns(t *testing.T) {
	config := NewConfig()
	config.RDYRedistributeInterval = time.Millisecond
	nsqds := []*rdyNSQD{newRDYNSQD(t, 0), newRDYNSQD(t, 0), newRDYNSQD(t, 0)}
	q := newRDYConsumer(t, config, succeed, nsqds...)
	defer stopConsumer(t, q)
	for _, c := range q.conns() {
		atomic.StoreInt64(&c.lastMsgTimestamp, 0) // as if idle for a long time
	}
	waitFor(t, "all have RDY twice", func() bool {
		return !slices.ContainsFunc(nsqds, func(n *rdyNSQD) bool { return atomic.LoadInt32(&n.received) < 2 })
	})
}

// connections have to end up with the last RDY, even with concurrent updates
// (mostly useful with -race)
func TestConsumerRDYInOrder(t *testing.T) {
	q := newRDYConsumer(t, NewConfig(), succeed)
	defer q.exit()
	var conns []*Conn
	for i := 0; i < 200; i++ { // enough for this to take a moment
		c := NewConn("", &q.config, &consumerConnDelegate{q})
		q.updateState(func(s *consumerState) (e effects) {
			c.state, e = s.opened(2500)
			c.state.conn = c
			return e
		})
		conns = append(conns, c)
	}
	for round := 0; round < 300 && !t.Failed(); round++ {
		var wg sync.WaitGroup
		for i := 1; i <= 4; i++ {
			wg.Add(1)
			go func(maxInFlight int) {
				defer wg.Done()
				q.ChangeMaxInFlight(maxInFlight)
			}(i * len(conns))
		}
		wg.Wait()
		for i, c := range conns {
			if got := atomic.LoadInt64(&c.wantedRdy); got != c.state.rdy {
				t.Errorf("round %d: connection %d has RDY %d, want %d", round, i, got, c.state.rdy)
				break
			}
		}
	}
}

// count returns how many times nsqd received a command
func (n *rdyNSQD) count(command string) int {
	n.mtx.Lock()
	defer n.mtx.Unlock()
	count := 0
	for _, c := range n.commands {
		if c == command {
			count++
		}
	}
	return count
}

var (
	testFinish  = strings.TrimSpace(Finish(MessageID{'m'}).String())
	testRequeue = strings.TrimSpace(Requeue(MessageID{'m'}, 0).String())
)

func TestConsumerStopReturnsMessages(t *testing.T) {
	config := NewConfig()
	config.MaxInFlight = 20
	n := newRDYNSQD(t, 20)
	var started int32
	finish := make(chan struct{})
	block := HandlerFunc(func(*Message) error {
		atomic.AddInt32(&started, 1)
		<-finish
		return nil
	})
	q := newRDYConsumer(t, config, block, n)
	q.returnTimeout = 50 * time.Millisecond
	waitFor(t, "all handlers have a message", func() bool { return atomic.LoadInt32(&started) == 5 })
	q.Stop()
	waitFor(t, "the others are returned", func() bool { return n.count(testRequeue) == 15 })
	select {
	case <-q.StopChan:
		t.Fatal("did not wait for the handlers")
	default:
	}
	// they can still finish what they started
	close(finish)
	stopConsumer(t, q)
	waitFor(t, "the handlers finish", func() bool { return n.count(testFinish) == 5 })
	if got := atomic.LoadInt32(&started); got != 5 {
		t.Fatalf("handlers got %d messages, want 5", got)
	}
}

// until then, handlers continue with in-flight messages
func TestConsumerStopFinishesMessages(t *testing.T) {
	config := NewConfig()
	config.MaxInFlight = 20
	n := newRDYNSQD(t, 20)
	started, finish := make(chan struct{}, 20), make(chan struct{})
	block := HandlerFunc(func(*Message) error {
		started <- struct{}{}
		<-finish
		return nil
	})
	q := newRDYConsumer(t, config, block, n)
	for i := 0; i < 5; i++ {
		<-started
	}
	q.Stop()
	close(finish)
	stopConsumer(t, q)
	waitFor(t, "all are finished", func() bool { return n.count(testFinish) == 20 })
	if got := n.count(testRequeue); got != 0 {
		t.Fatalf("%d messages were returned", got)
	}
}

// even if a handler becomes available at the same time
func TestConsumerReturnsBeforeHandling(t *testing.T) {
	config := NewConfig()
	config.MaxInFlight = 20
	n := newRDYNSQD(t, 20)
	handle := HandlerFunc(func(*Message) error {
		t.Error("a handler got a message")
		return nil
	})
	q := newRDYConsumer(t, config, handle)
	q.returnMessages()
	close(n.identify)
	if err := q.ConnectToNSQD(n.addr()); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "all are returned", func() bool { return n.count(testRequeue) == 20 })
	stopConsumer(t, q)
}

// Stop doesn't wait forever for a handler, which can still respond later
func TestConsumerStopGivesUp(t *testing.T) {
	n := newRDYNSQD(t, 1)
	started, finish := make(chan struct{}), make(chan struct{})
	block := HandlerFunc(func(*Message) error {
		close(started)
		<-finish
		return nil
	})
	q := newRDYConsumer(t, NewConfig(), block, n)
	q.stopTimeout = 50 * time.Millisecond
	<-started
	stopConsumer(t, q)
	close(finish)
	waitFor(t, "the connection closes", func() bool { return q.Stats().Connections == 0 })
}

// nsqd gets one response per message, no matter what the handler does
func TestConsumerAnswersOnce(t *testing.T) {
	config := NewConfig()
	config.MaxInFlight = 5
	n := newRDYNSQD(t, 5)
	var calls int32
	later := make(chan *Message, 2)
	handle := HandlerFunc(func(m *Message) error {
		switch atomic.AddInt32(&calls, 1) {
		case 1:
			m.Finish()
			m.Touch()
		case 2:
			m.RequeueWithoutBackoff(0)
		case 3:
			m.Finish()
			return io.ErrUnexpectedEOF
		case 4:
			m.DisableAutoResponse()
			later <- m
		case 5:
			m.DisableAutoResponse()
			later <- m
			return io.ErrUnexpectedEOF
		}
		return nil
	})
	q := newRDYConsumer(t, config, handle, n)
	waitFor(t, "the first 3 are answered", func() bool {
		s := q.Stats()
		return s.MessagesFinished+s.MessagesRequeued >= 3
	})
	m := <-later
	m.RequeueWithoutBackoff(0)
	m.Finish()
	m = <-later
	m.Finish()
	m.RequeueWithoutBackoff(0)
	stopConsumer(t, q)
	waitFor(t, "nsqd has no connection", func() bool { return atomic.LoadInt32(&n.open) == 0 })

	n.mtx.Lock()
	var answers []string
	for _, c := range n.commands {
		if c == testFinish || strings.HasPrefix(c, "REQ") || strings.HasPrefix(c, "TOUCH") {
			answers = append(answers, c)
		}
	}
	n.mtx.Unlock()
	slices.Sort(answers)
	if want := []string{testFinish, testFinish, testFinish, testRequeue, testRequeue}; !slices.Equal(answers, want) {
		t.Errorf("nsqd got %q, want %q", answers, want)
	}
	if s := q.Stats(); s.MessagesReceived != 5 || s.MessagesFinished != 3 || s.MessagesRequeued != 2 {
		t.Errorf("got %+v", *s)
	}
}

// a connection keeps its RDY until one of the timeouts
func TestConsumerYieldsAfterTimeout(t *testing.T) {
	config := NewConfig()
	config.MaxInFlight = 1
	nsqds := []*rdyNSQD{newRDYNSQD(t, 0), newRDYNSQD(t, 0)}
	q := newRDYConsumer(t, config, succeed, nsqds...)
	defer stopConsumer(t, q)
	hasRDY := func(c *Conn) bool {
		q.mtx.RLock()
		defer q.mtx.RUnlock()
		return c.state.rdy == 1
	}

	for name, timestamp := range map[string]func(*Conn) *int64{
		"low_rdy_idle_timeout": func(c *Conn) *int64 { return &c.lastMsgTimestamp },
		"low_rdy_timeout":      func(c *Conn) *int64 { return &c.lastRdyTimestamp },
	} {
		conns := q.conns()
		c := conns[slices.IndexFunc(conns, hasRDY)]
		waitFor(t, "it sends RDY", func() bool { return c.RDY() == 1 })
		q.updateState(q.redistributeRDY)
		if !hasRDY(c) {
			t.Errorf("%s: gave up its RDY too early", name)
		}
		atomic.StoreInt64(timestamp(c), 0)
		q.updateState(q.redistributeRDY)
		if hasRDY(c) {
			t.Errorf("%s: did not give up its RDY", name)
		}
	}
}

// stop reconnecting when the nsqd is removed
func TestConsumerDisconnectWhileReconnecting(t *testing.T) {
	config := NewConfig()
	config.LookupdPollInterval = 10 * time.Millisecond
	n := newRDYNSQD(t, 0)
	q := newRDYConsumer(t, config, succeed, n)
	defer stopConsumer(t, q)
	reconnecting := func() bool {
		q.mtx.RLock()
		defer q.mtx.RUnlock()
		return q.reconnecting[n.addr()]
	}
	n.Close()
	n.closeConns()
	waitFor(t, "it connects again", reconnecting)
	if err := q.DisconnectFromNSQD(n.addr()); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the loop ends", func() bool { return !reconnecting() })
	if err := q.DisconnectFromNSQD(n.addr()); err != ErrNotConnected {
		t.Fatalf("got %v, want %v", err, ErrNotConnected)
	}
}

// query nsqlookupd as soon as a connection closes, and don't let an nsqd that
// doesn't respond hold up the others
func TestConsumerLookupdReconnects(t *testing.T) {
	down, up := newRDYNSQD(t, 0), newRDYNSQD(t, 0)
	down.Close()
	close(up.identify)
	lookupd := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("X-NSQ-Content-Type", "nsq; version=1.0")
		fmt.Fprintf(w, `{"producers":[
			{"broadcast_address":"127.0.0.1","tcp_port":%d},
			{"broadcast_address":"127.0.0.1","tcp_port":%d}]}`,
			down.Addr().(*net.TCPAddr).Port, up.Addr().(*net.TCPAddr).Port)
	}))
	defer lookupd.Close()

	config := NewConfig()
	config.LookupdPollJitter = 0
	q := newRDYConsumer(t, config, succeed)
	defer stopConsumer(t, q)
	if err := q.ConnectToNSQLookupd(lookupd.Listener.Addr().String()); err != nil {
		t.Fatal(err)
	}
	for want := int32(1); want <= 2; want++ {
		waitFor(t, "it connects", func() bool { return atomic.LoadInt32(&up.received) == want })
		if want == 1 {
			atomic.StoreInt64(&up.rdy, 0)
			up.closeConns()
		}
	}
	q.mtx.RLock()
	defer q.mtx.RUnlock()
	if len(q.reconnecting) != 0 {
		t.Error("it also connects again without nsqlookupd")
	}
}

// otherwise nsqd closes the connection
func TestConsumerAnswersHeartbeat(t *testing.T) {
	n := newRDYNSQD(t, 0)
	q := newRDYConsumer(t, NewConfig(), succeed, n)
	defer stopConsumer(t, q)
	eventually(t, []int64{1}, n)
	n.mtx.Lock()
	n.conns[0].Write(framedResponse(FrameTypeResponse, []byte("_heartbeat_")))
	n.mtx.Unlock()
	waitFor(t, "nsqd gets NOP", func() bool { return n.count("NOP") == 1 })
}

// Stop used to wait for the nsqlookupd request to time out (a minute by
// default, up to 3 times)
func TestConsumerStopWhileQueryingLookupd(t *testing.T) {
	var requests int32
	answer := make(chan struct{})
	lookupd := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if atomic.AddInt32(&requests, 1) > 1 {
			<-answer
		}
		w.Write([]byte(`{"producers":[]}`))
	}))
	defer lookupd.Close()
	defer close(answer)

	config := NewConfig()
	config.LookupdPollInterval = 10 * time.Millisecond
	q := newRDYConsumer(t, config, succeed)
	if err := q.ConnectToNSQLookupd(lookupd.Listener.Addr().String()); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "another request", func() bool { return atomic.LoadInt32(&requests) > 1 })
	stopConsumer(t, q)
}

// Stop might already be waiting for the goroutine this starts (only -race
// catches it)
func TestConsumerStopWhileConnectingToLookupd(t *testing.T) {
	config := NewConfig()
	// logging takes a lock, which hides races
	config.Logger = slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError + 1}))
	q := newRDYConsumer(t, config, succeed)
	requested := make(chan struct{})
	lookupd := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(requested)
		time.Sleep(20 * time.Millisecond) // waiting for Stop would hide the race
	}))
	defer lookupd.Close()
	go func() {
		<-requested
		q.Stop()
	}()
	q.ConnectToNSQLookupd(lookupd.Listener.Addr().String())
	<-q.StopChan
}

// StopChan was never closed
func TestConsumerStopWithoutHandlers(t *testing.T) {
	config := NewConfig()
	config.Logger = nullLogger
	q, err := NewConsumer("rdy", "ch", config)
	if err != nil {
		t.Fatal(err)
	}
	stopConsumer(t, q)
}

// Consumers with the same Config share the strategy (only -race catches it)
func TestConsumersShareFullJitter(t *testing.T) {
	config := NewConfig()
	config.Logger = nullLogger
	if err := config.Set("backoff_strategy", "full_jitter"); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		q, err := NewConsumer("rdy", "ch", config)
		if err != nil {
			t.Fatal(err)
		}
		defer q.exit()
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				q.config.BackoffStrategy.Calculate(1)
			}
		}()
	}
	wg.Wait()
}

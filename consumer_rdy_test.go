package nsq

import (
	"bufio"
	"encoding/binary"
	"io"
	"net"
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

	mtx      sync.Mutex
	commands []string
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
			go n.serve(conn)
		}
	}()
	return n
}

func (n *rdyNSQD) serve(conn net.Conn) {
	defer conn.Close()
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
		n.commands = append(n.commands, name)
		n.mtx.Unlock()
		switch name {
		case "IDENTIFY":
			var size uint32
			binary.Read(r, binary.BigEndian, &size)
			io.CopyN(io.Discard, r, int64(size))
			<-n.identify
			conn.Write(framedResponse(FrameTypeResponse, []byte("OK")))
		case "SUB":
			conn.Write(framedResponse(FrameTypeResponse, []byte("OK")))
		case "RDY":
			var count int64
			for _, d := range params {
				count = count*10 + int64(d-'0')
			}
			atomic.StoreInt64(&n.rdy, count)
		case "FIN", "REQ":
			inFlight--
		case "CLS":
			atomic.StoreInt32(&n.closing, 1)
			atomic.StoreInt64(&n.rdy, 0)
			conn.Write(framedResponse(FrameTypeResponse, []byte("CLOSE_WAIT")))
		}
		for inFlight < atomic.LoadInt64(&n.rdy) && atomic.AddInt32(&n.messages, -1) >= 0 {
			inFlight++
			conn.Write(framedResponse(FrameTypeMessage, frameMessage(NewMessage(MessageID{'m'}, []byte("x")))))
		}
	}
}

func (n *rdyNSQD) addr() string { return n.Addr().String() }

// newRDYConsumer returns a Consumer that is connected to nsqds
func newRDYConsumer(t *testing.T, config *Config, handler Handler, nsqds ...*rdyNSQD) *Consumer {
	config.Logger = nullLogger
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

// #326: neither does the loop that connects again
func TestConsumerStopWhileReconnecting(t *testing.T) {
	config := NewConfig()
	config.LookupdPollInterval = 10 * time.Millisecond
	for i := 0; i < 20; i++ {
		n := newRDYNSQD(t, 1)
		q := newRDYConsumer(t, config, succeed, n)
		q.conns()[0].conn.Close()
		time.Sleep(time.Duration(i%20) * time.Millisecond)
		stopConsumer(t, q)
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

package nsq

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"testing"
	"time"
)

func TestProducerContextAlreadyDone(t *testing.T) {
	config := NewConfig()
	config.Logger = nullLogger
	w, err := NewProducer("127.0.0.1:0", config)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Stop()
	w.newConn = func() producerConn {
		t.Error("connect attempted")
		return newMockProducerConn(&producerConnDelegate{w})
	}
	p := &ProducerPool{Producers: []*Producer{w}}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	body := []byte("body")
	for name, err := range map[string]error{
		"Ping":                 w.PingWithContext(ctx),
		"Publish":              w.PublishWithContext(ctx, "topic", body),
		"MultiPublish":         w.MultiPublishWithContext(ctx, "topic", [][]byte{body}),
		"DeferredPublish":      w.DeferredPublishWithContext(ctx, "topic", time.Second, body),
		"PublishAsync":         w.PublishAsyncWithContext(ctx, "topic", body, nil),
		"MultiPublishAsync":    w.MultiPublishAsyncWithContext(ctx, "topic", [][]byte{body}, nil),
		"DeferredPublishAsync": w.DeferredPublishAsyncWithContext(ctx, "topic", time.Second, body, nil),
		"Pool.Publish":         p.PublishWithContext(ctx, "topic", body),
		"Pool.MultiPublish":    p.MultiPublishWithContext(ctx, "topic", [][]byte{body}),
		"Pool.DeferredPublish": p.DeferredPublishWithContext(ctx, "topic", time.Second, body),
	} {
		if err != context.Canceled {
			t.Errorf("%s: got %v, want %v", name, err, context.Canceled)
		}
	}
}

type ioErrorDelegate struct {
	producerConnDelegate // any other method is unexpected
	errs                 chan error
}

func (d *ioErrorDelegate) OnIOError(_ *Conn, err error) { d.errs <- err }
func (d *ioErrorDelegate) OnClose(*Conn)                {}

// stalledConn returns a Conn to a server that completes the handshake and then
// stops reading. If resume is not nil, sending on it a length makes the server
// read that many bytes and send them back on it.
func stalledConn(t *testing.T, writeTimeout time.Duration, resume chan []byte) (*Conn, *ioErrorDelegate) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	t.Cleanup(func() {
		close(done)
		ln.Close()
	})
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		var size int32
		io.ReadFull(conn, make([]byte, len("  V2IDENTIFY\n")))
		binary.Read(conn, binary.BigEndian, &size)
		io.CopyN(io.Discard, conn, int64(size))
		binary.Write(conn, binary.BigEndian, []int32{6, FrameTypeResponse})
		conn.Write([]byte("OK"))
		select {
		case b := <-resume:
			io.ReadFull(conn, b)
			resume <- b
			<-done
		case <-done:
		}
	}()

	config := NewConfig()
	config.Logger = nullLogger
	config.WriteTimeout = writeTimeout
	delegate := &ioErrorDelegate{errs: make(chan error, 4)}
	c := NewConn(ln.Addr().String(), config, delegate)
	if _, err := c.ConnectWithContext(context.Background()); err != nil {
		t.Fatal(err)
	}
	return c, delegate
}

// blockedWrite starts a write too large to complete against a stalledConn, and
// returns the channel its result is sent on.
func blockedWrite(c *Conn, ctx context.Context, body []byte) chan error {
	result := make(chan error, 1)
	go func() { result <- c.WriteCommandWithContext(ctx, Publish("topic", body)) }()
	for len(c.writeSem) == 0 {
		time.Sleep(time.Millisecond)
	}
	return result
}

// Giving up on a write must neither interrupt it nor close the connection; only
// WriteTimeout does that.
func TestConnWriteCommandWithContext(t *testing.T) {
	c, delegate := stalledConn(t, 2*time.Second, nil)

	// the deadline left over from the handshake must not be what ends the
	// write
	c.conn.SetWriteDeadline(time.Time{})

	writeCtx, cancelWrite := context.WithCancel(context.Background())
	// far larger than the socket buffers, so the write cannot complete
	blocked := blockedWrite(c, writeCtx, make([]byte, 64<<20))

	// waiting for another write can be abandoned
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := c.WriteCommandWithContext(ctx, Nop()); err != context.DeadlineExceeded {
		t.Errorf("got %v, want %v", err, context.DeadlineExceeded)
	}

	// as can the write itself, which carries on
	cancelWrite()
	if err := <-blocked; err != context.Canceled {
		t.Errorf("got %v, want %v", err, context.Canceled)
	}
	if len(c.writeSem) != 1 {
		t.Error("write was interrupted")
	}
	select {
	case err := <-delegate.errs:
		t.Fatalf("unexpected IO error %v", err)
	default:
	}

	select {
	case err := <-delegate.errs:
		var netErr net.Error
		if !errors.As(err, &netErr) || !netErr.Timeout() {
			t.Errorf("IO error %v, want a timeout", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("write was not bounded by WriteTimeout")
	}
	if err := c.conn.SetDeadline(time.Time{}); !errors.Is(err, net.ErrClosed) {
		t.Errorf("got %v from the socket, want it closed", err)
	}

	// nsqd would read anything sent after a partial command as part of it
	if err := c.WriteCommandWithContext(context.Background(), Nop()); err == nil {
		t.Error("wrote after a partial write")
	}
}

// The body belongs to the caller again once it gives up, so the write that
// carries on must not refer to it.
func TestConnAbandonedWriteCopiesCommand(t *testing.T) {
	resume := make(chan []byte)
	c, _ := stalledConn(t, time.Minute, resume)

	body := bytes.Repeat([]byte("a"), 64<<20)
	ctx, cancel := context.WithCancel(context.Background())
	blocked := blockedWrite(c, ctx, body)
	cancel()
	if err := <-blocked; err != context.Canceled {
		t.Fatalf("got %v, want %v", err, context.Canceled)
	}
	for i := range body {
		body[i] = 'b'
	}

	header := len("PUB topic\n") + 4
	resume <- make([]byte, header+len(body))
	if got := (<-resume)[header:]; bytes.Count(got, []byte("a")) != len(body) {
		t.Error("the write used the caller's body after returning")
	}
}

// lateContext becomes done after its first Err call, standing in for one that is
// cancelled between waiting to write and writing.
type lateContext struct {
	context.Context
	calls int
}

func (c *lateContext) Err() error {
	c.calls++
	if c.calls == 1 {
		return nil
	}
	return context.Canceled
}

func TestConnContextDoneBeforeWrite(t *testing.T) {
	c, delegate := stalledConn(t, time.Minute, nil)

	ctx := &lateContext{Context: context.Background()}
	if err := c.WriteCommandWithContext(ctx, Nop()); err != context.Canceled {
		t.Errorf("got %v, want %v", err, context.Canceled)
	}
	select {
	case err := <-delegate.errs:
		t.Errorf("unexpected IO error %v", err)
	default:
	}
	if err := c.WriteCommandWithContext(context.Background(), Nop()); err != nil {
		t.Errorf("connection is unusable: %v", err)
	}
}

// Once ctx is done, the pool must not move on to another producer.
func TestProducerPoolStopsWhenContextDone(t *testing.T) {
	p := newTestPool(t, nodeOK, nodeOK)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	attempts := 0
	err := p.retry(ctx, "topic", func(*Producer) error {
		attempts++
		cancel()
		return ctx.Err()
	})
	if err != context.Canceled || attempts != 1 {
		t.Errorf("got %v after %d attempts", err, attempts)
	}
}

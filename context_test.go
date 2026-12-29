package nsq

import (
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
// stops reading.
func stalledConn(t *testing.T) (*Conn, *ioErrorDelegate) {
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
		<-done
	}()

	config := NewConfig()
	config.Logger = nullLogger
	config.WriteTimeout = time.Minute
	delegate := &ioErrorDelegate{errs: make(chan error, 4)}
	c := NewConn(ln.Addr().String(), config, delegate)
	if _, err := c.ConnectWithContext(context.Background()); err != nil {
		t.Fatal(err)
	}
	return c, delegate
}

func TestConnWriteCommandWithContext(t *testing.T) {
	c, delegate := stalledConn(t)

	writeCtx, cancelWrite := context.WithCancel(context.Background())
	blocked := make(chan error, 1)
	// far larger than the socket buffers, so the write cannot complete
	go func() { blocked <- c.WriteCommandWithContext(writeCtx, Publish("topic", make([]byte, 64<<20))) }()
	for len(c.writeSem) == 0 {
		time.Sleep(time.Millisecond)
	}

	// waiting for another write can be abandoned, without harm to the connection
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := c.WriteCommandWithContext(ctx, Nop()); err != context.DeadlineExceeded {
		t.Errorf("got %v, want %v", err, context.DeadlineExceeded)
	}
	select {
	case err := <-delegate.errs:
		t.Fatalf("unexpected IO error %v", err)
	default:
	}

	cancelWrite()
	select {
	case err := <-blocked:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("got %v, want %v", err, context.Canceled)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("write was not abandoned")
	}
	if err := <-delegate.errs; !errors.Is(err, context.Canceled) {
		t.Errorf("IO error %v, want %v", err, context.Canceled)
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
	c, delegate := stalledConn(t)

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

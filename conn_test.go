package nsq

import (
	"bufio"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

type noopConnDelegate struct{}

func (d *noopConnDelegate) OnResponse(c *Conn, data []byte)       {}
func (d *noopConnDelegate) OnError(c *Conn, data []byte)          {}
func (d *noopConnDelegate) OnMessage(c *Conn, m *Message)         {}
func (d *noopConnDelegate) OnMessageFinished(c *Conn, m *Message) {}
func (d *noopConnDelegate) OnMessageRequeued(c *Conn, m *Message) {}
func (d *noopConnDelegate) OnBackoff(c *Conn)                     {}
func (d *noopConnDelegate) OnContinue(c *Conn)                    {}
func (d *noopConnDelegate) OnResume(c *Conn)                      {}
func (d *noopConnDelegate) OnIOError(c *Conn, err error)          {}
func (d *noopConnDelegate) OnHeartbeat(c *Conn)                   {}
func (d *noopConnDelegate) OnClose(c *Conn)                       {}

// serveHandshake accepts a single connection, reads the protocol magic and
// the IDENTIFY command, answers with the provided frame and then waits for
// the client to hang up. The result of that final read is sent on the
// returned channel.
func serveHandshake(t *testing.T, frameType int32, body []byte) (addr string, closed <-chan error) {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen failed - %s", err)
	}
	t.Cleanup(func() { ln.Close() })

	closedChan := make(chan error, 1)
	go func() {
		defer ln.Close()

		conn, err := ln.Accept()
		if err != nil {
			closedChan <- err
			return
		}
		defer conn.Close()

		magic := make([]byte, 4)
		if _, err := io.ReadFull(conn, magic); err != nil {
			closedChan <- err
			return
		}

		rdr := bufio.NewReader(conn)
		if _, err := rdr.ReadBytes('\n'); err != nil { // IDENTIFY
			closedChan <- err
			return
		}
		sizeBuf := make([]byte, 4)
		if _, err := io.ReadFull(rdr, sizeBuf); err != nil {
			closedChan <- err
			return
		}
		bodyBuf := make([]byte, binary.BigEndian.Uint32(sizeBuf))
		if _, err := io.ReadFull(rdr, bodyBuf); err != nil {
			closedChan <- err
			return
		}

		if _, err := conn.Write(framedResponse(frameType, body)); err != nil {
			closedChan <- err
			return
		}

		conn.SetReadDeadline(time.Now().Add(1500 * time.Millisecond))
		buf := make([]byte, 1)
		n, err := conn.Read(buf)
		if n > 0 {
			closedChan <- io.ErrUnexpectedEOF
			return
		}
		closedChan <- err
	}()

	return ln.Addr().String(), closedChan
}

func TestConnConnectClosesConnectionOnFailure(t *testing.T) {
	tests := []struct {
		name      string
		frameType int32
		body      []byte
	}{
		{"auth required", FrameTypeResponse, []byte(`{"auth_required":true}`)},
		{"identify error", FrameTypeError, []byte("E_BAD_BODY IDENTIFY failed")},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			addr, closed := serveHandshake(t, tc.frameType, tc.body)

			config := NewConfig()
			config.Logger = nullLogger
			conn := NewConn(addr, config, &noopConnDelegate{})

			if _, err := conn.Connect(); err == nil {
				t.Fatalf("expected Connect to fail")
			}

			select {
			case err := <-closed:
				if err != io.EOF {
					t.Fatalf("expected client to close the connection, got %v", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatalf("connection was left open after failed Connect")
			}
		})
	}
}

// finishDelegate finishes all messages, like using Conn without a Consumer
type finishDelegate struct {
	noopConnDelegate
	messages int32
}

func (d *finishDelegate) OnMessage(_ *Conn, m *Message) {
	atomic.AddInt32(&d.messages, 1)
	go m.Finish()
}

// without a Consumer, the first FIN used to send RDY 0
func TestConnSetRDY(t *testing.T) {
	n := newRDYNSQD(t, 5)
	close(n.identify)
	config := NewConfig()
	config.Logger = nullLogger
	d := &finishDelegate{}
	c := NewConn(n.addr(), config, d)
	if _, err := c.Connect(); err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	c.WriteCommand(Subscribe("rdy", "ch"))
	c.SetRDY(1)
	c.WriteCommand(Ready(1))
	waitFor(t, "it gets all messages", func() bool { return atomic.LoadInt32(&d.messages) == 5 })
}

// this used to panic
func TestConnEmptyIdentifyResponse(t *testing.T) {
	addr, _ := serveHandshake(t, FrameTypeResponse, nil)
	config := NewConfig()
	config.Logger = nullLogger
	c := NewConn(addr, config, &noopConnDelegate{})
	if _, err := c.Connect(); errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
	c.Close()
}

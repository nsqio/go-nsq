//go:build go1.25

package nsq

import (
	"bytes"
	"errors"
	"net"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// flushRecorder records the commands in each flush, tests read it while
// writeLoop is blocked
type flushRecorder struct {
	buf     bytes.Buffer
	flushes []string
	err     error
}

func (r *flushRecorder) Write(p []byte) (int, error) { return r.buf.Write(p) }

func (r *flushRecorder) Flush() error {
	r.flushes = append(r.flushes, r.buf.String())
	r.buf.Reset()
	return r.err
}

// commands returns how many commands each flush had
func (r *flushRecorder) commands() []int {
	var n []int
	for _, f := range r.flushes {
		n = append(n, bytes.Count([]byte(f), []byte("\n")))
	}
	return n
}

// gateDelegate blocks writeLoop on the first FIN, so that other commands queue
// up
type gateDelegate struct {
	noopConnDelegate
	gate     chan struct{}
	ioErrors atomic.Int32
	onClose  func()
}

func (d *gateDelegate) OnMessageFinished(*Conn, *Message) { <-d.gate }
func (d *gateDelegate) OnBackoff(c *Conn)                 { c.requestRDY(0) }
func (d *gateDelegate) OnIOError(*Conn, error)            { d.ioErrors.Add(1) }
func (d *gateDelegate) OnClose(*Conn) {
	if d.onClose != nil {
		d.onClose()
	}
}

// startWriteLoop returns a Conn that only runs writeLoop, and writes to the
// recorder instead of its socket
func startWriteLoop(t *testing.T, inFlight int64) (*Conn, *gateDelegate, *flushRecorder) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	socket, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { socket.Close() })

	config := NewConfig()
	config.Logger = nullLogger
	d := &gateDelegate{gate: make(chan struct{})}
	w := &flushRecorder{}
	c := NewConn(ln.Addr().String(), config, d)
	c.conn = socket.(*net.TCPConn)
	c.w = w
	c.messagesInFlight = inFlight
	c.wg.Add(1)
	go c.writeLoop()
	return c, d, w
}

func finish(c *Conn, count int) {
	for range count {
		go c.onMessageFinish(NewMessage(MessageID{}, nil))
	}
	synctest.Wait()
}

// waitForClose advances the fake clock for the ticker in cleanup
func waitForClose() {
	time.Sleep(time.Second)
	synctest.Wait()
}

func equal(a, b []int) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestConnSendsOneCommandAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, d, w := startWriteLoop(t, 3)
		close(d.gate)

		// nothing else is queued, and synctest doesn't advance the clock
		for i, want := range [][]int{{1}, {1, 1}, {1, 1, 1}} {
			finish(c, 1)
			if got := w.commands(); !equal(got, want) {
				t.Fatalf("after message %d flushed %v, want %v", i+1, got, want)
			}
		}
		c.onMessageTouch(NewMessage(MessageID{}, nil))
		synctest.Wait()
		if got := w.commands(); !equal(got, []int{1, 1, 1, 1}) {
			t.Fatalf("flushed %v after a TOUCH", got)
		}
		c.close()
		waitForClose()
	})
}

func TestConnSendsWaitingCommandsTogether(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, d, w := startWriteLoop(t, 2*maxUnflushedCommands+10)

		finish(c, 1) // blocks at the gate
		finish(c, 2*maxUnflushedCommands+9)
		if len(w.flushes) != 0 {
			t.Fatalf("flushed %v before anything was written", w.commands())
		}
		close(d.gate)
		synctest.Wait()

		want := []int{maxUnflushedCommands, maxUnflushedCommands, 10}
		if got := w.commands(); !equal(got, want) {
			t.Errorf("flushed %v, want %v", got, want)
		}
		if w.buf.Len() != 0 {
			t.Errorf("%d bytes were never flushed", w.buf.Len())
		}
		c.close()
		waitForClose()
	})
}

func TestConnFlushesBeforeClosing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const count = 20
		c, d, w := startWriteLoop(t, count)
		closed := false
		d.onClose = func() {
			closed = true
			if w.buf.Len() != 0 {
				t.Errorf("closed with %d bytes to flush", w.buf.Len())
			}
		}

		finish(c, count)
		// the last of them closes the connection
		atomic.StoreInt32(&c.closeFlag, 1)
		close(d.gate)
		waitForClose()

		if !closed {
			t.Error("the connection did not close")
		}
		if got := w.commands(); !equal(got, []int{count}) {
			t.Errorf("flushed %v, want all %d at once", got, count)
		}
	})
}

// messages can still arrive while we send the last FIN. writeLoop then closes
// the connection with others queued, and has to flush the ones it took
func TestConnFlushesWhenOthersArriveBeforeClosing(t *testing.T) {
	for _, others := range []int{1, 3} {
		t.Run(strconv.Itoa(others), func(t *testing.T) {
			// select decides how many of the others it takes
			for range 50 {
				synctest.Test(t, func(t *testing.T) {
					c, d, w := startWriteLoop(t, 1)
					closed := false
					d.onClose = func() {
						closed = true
						if w.buf.Len() != 0 {
							t.Errorf("closed with %d bytes to flush, after %v", w.buf.Len(), w.commands())
						}
					}

					finish(c, 1) // blocks at the gate, nothing else in flight
					atomic.AddInt64(&c.messagesInFlight, int64(others))
					finish(c, others)
					c.Close()
					close(d.gate)
					waitForClose()

					if !closed {
						t.Error("the connection did not close")
					}
					if len(w.flushes) == 0 {
						t.Error("the first answer was not sent")
					}
				})
			}
		})
	}
}

func TestConnClosesWhenFlushFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, d, w := startWriteLoop(t, 1)
		w.err = errors.New("broken pipe")
		closed := false
		d.onClose = func() { closed = true }
		close(d.gate)

		finish(c, 1)
		waitForClose()

		if !closed {
			t.Error("the connection did not close")
		}
		if n := d.ioErrors.Load(); n != 1 {
			t.Errorf("OnIOError was called %d times, want 1", n)
		}
	})
}

// handlers don't wait for their FIN to be sent
func TestConnHandlersDoNotWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, d, w := startWriteLoop(t, maxUnsentAnswers+1)

		finish(c, 1) // blocks at the gate
		for range maxUnsentAnswers {
			c.onMessageFinish(NewMessage(MessageID{}, nil)) // panics if it blocks forever
		}
		close(d.gate)
		synctest.Wait()

		if got := w.commands(); !equal(got, []int{maxUnflushedCommands, 1}) {
			t.Errorf("flushed %v", got)
		}
		c.close()
		waitForClose()
	})
}

// RDY 0 has to go before the REQ that caused it, also when they're flushed
// together, otherwise nsqd can send another message
func TestConnSendsRDYBeforeItsAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, d, w := startWriteLoop(t, 3)
		c.wantedRdy = 5
		c.SetRDY(5)

		finish(c, 1) // blocks at the gate
		c.onMessageRequeue(NewMessage(MessageID{}, nil), 0, true)
		c.onMessageFinish(NewMessage(MessageID{}, nil))
		close(d.gate)
		synctest.Wait()

		if len(w.flushes) != 1 {
			t.Fatalf("flushed %q, want all at once", w.flushes)
		}
		var names []string
		for _, line := range strings.Split(strings.TrimSpace(w.flushes[0]), "\n") {
			names = append(names, line[:3])
		}
		if got := strings.Join(names, " "); got != "FIN RDY REQ FIN" {
			t.Errorf("sent %s", got)
		}
		c.close()
		waitForClose()
	})
}

// after a failed write the connection stays open until handlers are done, and
// doesn't block them
func TestConnClosesAfterLastAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, d, w := startWriteLoop(t, 2)
		w.err = errors.New("broken pipe")
		closed := false
		d.onClose = func() { closed = true }
		close(d.gate)

		finish(c, 1) // fails
		waitForClose()
		touched := make(chan struct{})
		go func() {
			c.onMessageTouch(NewMessage(MessageID{}, nil))
			close(touched)
		}()
		synctest.Wait()
		select {
		case <-touched:
		default:
			t.Fatal("TOUCH blocks")
		}
		if closed {
			t.Error("it closed while a handler had a message")
		}
		finish(c, 1)
		waitForClose()
		if !closed {
			t.Error("it did not close")
		}
	})
}

// readLoop can still deliver a message until it exits
func TestConnClosesAfterReadLoop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, d, _ := startWriteLoop(t, 0)
		closed := false
		d.onClose = func() { closed = true }
		atomic.StoreInt32(&c.readLoopRunning, 1)

		c.close()
		waitForClose()
		if closed {
			t.Error("it closed while readLoop was running")
		}
		atomic.StoreInt32(&c.readLoopRunning, 0)
		waitForClose()
		if !closed {
			t.Error("it did not close")
		}
	})
}

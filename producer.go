package nsq

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/singleflight"
)

type producerConn interface {
	String() string
	SetLogger(logger, LogLevel, string)
	SetLoggerLevel(LogLevel)
	SetLoggerForLevel(logger, LogLevel, string)
	ConnectWithContext(context.Context) (*IdentifyResponse, error)
	Close() error
	WriteCommandWithContext(context.Context, *Command) error
}

// Producer is a high-level type to publish to NSQ.
//
// A Producer instance is 1:1 with a destination `nsqd`
// and will lazily connect to that instance (and re-connect)
// when Publish commands are executed.
//
// # Contexts
//
// A method that takes a context returns ctx.Err(), having sent nothing, if ctx
// is already done, or becomes done while waiting to hand the command to the
// connection. That includes time spent waiting to connect; a connect attempt is
// shared between callers and carries on for the others. Cancellation at the same
// moment as the handoff can go either way.
//
// A synchronous publish also returns ctx.Err() if ctx is done while waiting for
// the response. The command has been sent at that point, so `nsqd` may still
// accept the message. The connection, and other publishes on it, are unaffected.
// A command being written is not interrupted, and a synchronous publish does not
// return until its own write has finished. Config.WriteTimeout applies to each
// network write rather than to that wait as a whole, which can also include a
// write that was already in progress, so the return can be later than ctx's
// deadline by more than WriteTimeout.
//
// An async publish uses ctx only until it returns. Cancelling ctx afterwards has
// no effect on the publish or on what is sent to `doneChan`.
//
// Cancelling a publish can lose a message. If it should outlive the request that
// triggered it, do not pass the request's context directly; detach it and set a
// timeout instead:
//
//	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), timeout)
//	defer cancel()
//
// An error matching ctx.Err() does not mean that the message was not delivered.
type Producer struct {
	id     int64
	addr   string
	conn   producerConn
	config Config

	logger   []logger
	logLvl   LogLevel
	logGuard sync.RWMutex

	responseChan chan []byte
	errorChan    chan []byte
	closeChan    chan int

	transactionChan chan *ProducerTransaction
	transactions    []*ProducerTransaction
	state           int32

	concurrentProducers int32
	stopFlag            int32
	exitChan            chan int
	wg                  sync.WaitGroup
	guard               sync.Mutex
	connectGroup        singleflight.Group
	newConn             func() producerConn // replaced in tests
}

// ProducerTransaction is returned by the async publish methods
// to retrieve metadata about the command after the
// response is received.
type ProducerTransaction struct {
	cmd      *Command // nil once written
	doneChan chan *ProducerTransaction
	written  chan struct{} // if set, closed once cmd has been written
	Error    error         // the error (or nil) of the publish command
	Args     []interface{} // the slice of variadic arguments passed to the async publish method
}

func (t *ProducerTransaction) finish() {
	if t.doneChan != nil {
		t.doneChan <- t
	}
}

// NewProducer returns an instance of Producer for the specified address
//
// The only valid way to create a Config is via NewConfig, using a struct literal will panic.
// After Config is passed into NewProducer the values are no longer mutable (they are copied).
func NewProducer(addr string, config *Config) (*Producer, error) {
	err := config.Validate()
	if err != nil {
		return nil, err
	}

	p := &Producer{
		id: atomic.AddInt64(&instCount, 1),

		addr:   addr,
		config: *config,

		logger: make([]logger, int(LogLevelMax+1)),
		logLvl: levelUnset,

		transactionChan: make(chan *ProducerTransaction),
		exitChan:        make(chan int),
		responseChan:    make(chan []byte),
		errorChan:       make(chan []byte),
	}
	p.newConn = func() producerConn {
		return NewConn(p.addr, &p.config, &producerConnDelegate{p})
	}

	// Set default logger for all log levels
	if config.Logger != nil {
		l := &slogSink{config.Logger.With("producer_id", p.id)}
		for index := range p.logger {
			p.logger[index] = l
		}
	}
	return p, nil
}

// Ping calls [Producer.PingWithContext] with [context.Background].
//
// Deprecated: use [Producer.PingWithContext].
//
//go:fix inline
func (w *Producer) Ping() error {
	return w.PingWithContext(context.Background())
}

// PingWithContext causes the Producer to connect to it's configured nsqd (if not already
// connected) and send a `Nop` command, returning any error that might occur.
//
// This method can be used to verify that a newly-created Producer instance is
// configured correctly, rather than relying on the lazy "connect on Publish"
// behavior of a Producer.
//
// If ctx is done while the `Nop` command is waiting to be written, or is being
// written, ctx.Err() is returned and the write is left to finish, so the command
// may still be sent.
func (w *Producer) PingWithContext(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	if atomic.LoadInt32(&w.state) != StateConnected {
		err := w.connect(ctx)
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
	}

	// Written directly, as the router can be blocked delivering to a doneChan.
	// The connection is shared, so the write is not bound to ctx.
	conn := w.conn
	result := make(chan error, 1)
	go func() { result <- conn.WriteCommandWithContext(context.Background(), Nop()) }()

	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// SetLogger assigns the logger to use as well as a level
//
// The logger parameter is an interface that requires the following
// method to be implemented (such as the the stdlib log.Logger):
//
//	Output(calldepth int, s string)
//
// Deprecated: set Config.Logger to use log/slog.
func (w *Producer) SetLogger(l logger, lvl LogLevel) {
	w.logGuard.Lock()
	defer w.logGuard.Unlock()

	for level := range w.logger {
		w.logger[level] = l
	}
	w.logLvl = lvl
}

// SetLoggerForLevel assigns the same logger for specified `level`.
//
// Deprecated: set Config.Logger to use log/slog.
func (w *Producer) SetLoggerForLevel(l logger, lvl LogLevel) {
	w.logGuard.Lock()
	defer w.logGuard.Unlock()

	w.logger[lvl] = l
}

// SetLoggerLevel sets the package logging level.
//
// Deprecated: set the level on the slog.Handler instead. For records written
// with log/slog this level can only filter out more than the handler does; it
// cannot enable a level that the handler has disabled.
func (w *Producer) SetLoggerLevel(lvl LogLevel) {
	w.logGuard.Lock()
	defer w.logGuard.Unlock()

	w.logLvl = lvl
}

func (w *Producer) getLogger(lvl LogLevel) (logger, LogLevel) {
	w.logGuard.RLock()
	defer w.logGuard.RUnlock()

	return w.logger[lvl], w.logLvl
}

func (w *Producer) getLogLevel() LogLevel {
	w.logGuard.RLock()
	defer w.logGuard.RUnlock()

	return w.logLvl
}

// String returns the address of the Producer
func (w *Producer) String() string {
	return w.addr
}

// Stop initiates a graceful stop of the Producer (permanent)
//
// NOTE: this blocks until completion
func (w *Producer) Stop() {
	w.guard.Lock()
	if !atomic.CompareAndSwapInt32(&w.stopFlag, 0, 1) {
		w.guard.Unlock()
		return
	}
	w.log(LogLevelInfo, event("stopping", "nsqd", w.addr), "(%s) stopping", w.addr)
	close(w.exitChan)
	w.close()
	w.guard.Unlock()
	w.wg.Wait()
}

// PublishAsync calls [Producer.PublishAsyncWithContext] with [context.Background].
//
// Deprecated: use [Producer.PublishAsyncWithContext].
//
//go:fix inline
func (w *Producer) PublishAsync(topic string, body []byte, doneChan chan *ProducerTransaction,
	args ...interface{}) error {
	return w.PublishAsyncWithContext(context.Background(), topic, body, doneChan, args...)
}

// PublishAsyncWithContext publishes a message body to the specified topic
// but does not wait for the response from `nsqd`.
//
// When the Producer eventually receives the response from `nsqd`,
// the supplied `doneChan` (if specified)
// will receive a `ProducerTransaction` instance with the supplied variadic arguments
// and the response error if present
func (w *Producer) PublishAsyncWithContext(ctx context.Context, topic string, body []byte, doneChan chan *ProducerTransaction,
	args ...interface{}) error {
	return w.sendCommandAsync(ctx, Publish(topic, body), doneChan, args)
}

// MultiPublishAsync calls [Producer.MultiPublishAsyncWithContext] with [context.Background].
//
// Deprecated: use [Producer.MultiPublishAsyncWithContext].
//
//go:fix inline
func (w *Producer) MultiPublishAsync(topic string, body [][]byte, doneChan chan *ProducerTransaction,
	args ...interface{}) error {
	return w.MultiPublishAsyncWithContext(context.Background(), topic, body, doneChan, args...)
}

// MultiPublishAsyncWithContext publishes a slice of message bodies to the specified topic
// but does not wait for the response from `nsqd`.
//
// When the Producer eventually receives the response from `nsqd`,
// the supplied `doneChan` (if specified)
// will receive a `ProducerTransaction` instance with the supplied variadic arguments
// and the response error if present
func (w *Producer) MultiPublishAsyncWithContext(ctx context.Context, topic string, body [][]byte, doneChan chan *ProducerTransaction,
	args ...interface{}) error {
	cmd, err := MultiPublish(topic, body)
	if err != nil {
		return err
	}
	return w.sendCommandAsync(ctx, cmd, doneChan, args)
}

// Publish calls [Producer.PublishWithContext] with [context.Background].
//
// Deprecated: use [Producer.PublishWithContext].
//
//go:fix inline
func (w *Producer) Publish(topic string, body []byte) error {
	return w.PublishWithContext(context.Background(), topic, body)
}

// PublishWithContext synchronously publishes a message body to the specified topic, returning
// an error if publish failed
func (w *Producer) PublishWithContext(ctx context.Context, topic string, body []byte) error {
	return w.sendCommand(ctx, Publish(topic, body))
}

// MultiPublish calls [Producer.MultiPublishWithContext] with [context.Background].
//
// Deprecated: use [Producer.MultiPublishWithContext].
//
//go:fix inline
func (w *Producer) MultiPublish(topic string, body [][]byte) error {
	return w.MultiPublishWithContext(context.Background(), topic, body)
}

// MultiPublishWithContext synchronously publishes a slice of message bodies to the specified topic, returning
// an error if publish failed
func (w *Producer) MultiPublishWithContext(ctx context.Context, topic string, body [][]byte) error {
	cmd, err := MultiPublish(topic, body)
	if err != nil {
		return err
	}
	return w.sendCommand(ctx, cmd)
}

// DeferredPublish calls [Producer.DeferredPublishWithContext] with [context.Background].
//
// Deprecated: use [Producer.DeferredPublishWithContext].
//
//go:fix inline
func (w *Producer) DeferredPublish(topic string, delay time.Duration, body []byte) error {
	return w.DeferredPublishWithContext(context.Background(), topic, delay, body)
}

// DeferredPublishWithContext synchronously publishes a message body to the specified topic
// where the message will queue at the channel level until the timeout expires, returning
// an error if publish failed
func (w *Producer) DeferredPublishWithContext(ctx context.Context, topic string, delay time.Duration, body []byte) error {
	return w.sendCommand(ctx, DeferredPublish(topic, delay, body))
}

// DeferredPublishAsync calls [Producer.DeferredPublishAsyncWithContext] with [context.Background].
//
// Deprecated: use [Producer.DeferredPublishAsyncWithContext].
//
//go:fix inline
func (w *Producer) DeferredPublishAsync(topic string, delay time.Duration, body []byte,
	doneChan chan *ProducerTransaction, args ...interface{}) error {
	return w.DeferredPublishAsyncWithContext(context.Background(), topic, delay, body, doneChan, args...)
}

// DeferredPublishAsyncWithContext publishes a message body to the specified topic
// where the message will queue at the channel level until the timeout expires
// but does not wait for the response from `nsqd`.
//
// When the Producer eventually receives the response from `nsqd`,
// the supplied `doneChan` (if specified)
// will receive a `ProducerTransaction` instance with the supplied variadic arguments
// and the response error if present
func (w *Producer) DeferredPublishAsyncWithContext(ctx context.Context, topic string, delay time.Duration, body []byte,
	doneChan chan *ProducerTransaction, args ...interface{}) error {
	return w.sendCommandAsync(ctx, DeferredPublish(topic, delay, body), doneChan, args)
}

func (w *Producer) sendCommand(ctx context.Context, cmd *Command) error {
	t := &ProducerTransaction{
		cmd: cmd,
		// buffered so that the router is not blocked if we stop waiting
		doneChan: make(chan *ProducerTransaction, 1),
	}
	if ctx.Done() != nil {
		t.written = make(chan struct{})
	}

	if err := w.send(ctx, t); err != nil {
		return err
	}

	select {
	case <-t.doneChan:
		return t.Error
	case <-ctx.Done():
	}

	// cmd refers to the caller's message body, so do not return while it may
	// still be being written
	select {
	case <-t.written:
	case <-t.doneChan:
		return t.Error
	}

	// prefer a response that has already arrived
	select {
	case <-t.doneChan:
		return t.Error
	default:
		return ctx.Err()
	}
}

func (w *Producer) sendCommandAsync(ctx context.Context, cmd *Command, doneChan chan *ProducerTransaction,
	args []interface{}) error {
	return w.send(ctx, &ProducerTransaction{
		cmd:      cmd,
		doneChan: doneChan,
		Args:     args,
	})
}

// send connects if necessary and hands t to the router
func (w *Producer) send(ctx context.Context, t *ProducerTransaction) error {
	// keep track of how many outstanding producers we're dealing with
	// in order to later ensure that we clean them all up...
	atomic.AddInt32(&w.concurrentProducers, 1)
	defer atomic.AddInt32(&w.concurrentProducers, -1)

	if err := ctx.Err(); err != nil {
		return err
	}

	if atomic.LoadInt32(&w.state) != StateConnected {
		err := w.connect(ctx)
		if err != nil {
			return err
		}
		// select picks at random when the router and ctx are both ready
		if err := ctx.Err(); err != nil {
			return err
		}
	}

	select {
	case w.transactionChan <- t:
	case <-w.exitChan:
		return ErrStopped
	case <-ctx.Done():
		return ctx.Err()
	}

	return nil
}

// connect establishes the connection to nsqd, if there is not one already.
//
// Callers that arrive while an attempt is in flight wait for it and share its
// result, rather than each making their own attempt in turn.
//
// If ctx is done first, connect returns ctx.Err() and the attempt carries on,
// for the benefit of other and later callers.
func (w *Producer) connect(ctx context.Context) error {
	result := w.connectGroup.DoChan("connect", func() (interface{}, error) {
		// the attempt is shared, so it must not be bound to one caller's cancellation
		dialCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), w.connectTimeout())
		defer cancel()
		return nil, w.dial(dialCtx)
	})
	select {
	case r := <-result:
		return r.Err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// connectTimeout bounds a whole connect attempt: the dial, plus WriteTimeout
// for each message of the handshake.
//
// ReadTimeout is not used as it is sized for the gaps between messages on an
// established connection.
func (w *Producer) connectTimeout() time.Duration {
	messages := 3 // magic, IDENTIFY and its response
	if w.config.TlsV1 {
		messages += 2 // TLS handshake and OK
	}
	if w.config.Deflate {
		messages++ // OK
	}
	if w.config.Snappy {
		messages++ // OK
	}
	if w.config.AuthSecret != "" {
		messages += 2 // AUTH and its response
	}
	return w.config.DialTimeout + time.Duration(messages)*w.config.WriteTimeout
}

func (w *Producer) dial(ctx context.Context) error {
	w.guard.Lock()
	defer w.guard.Unlock()
	// Forget the attempt before releasing guard: a later caller must not be handed
	// this result, as the connection may have dropped by then.
	defer w.connectGroup.Forget("connect")

	if atomic.LoadInt32(&w.stopFlag) == 1 {
		return ErrStopped
	}

	state := atomic.LoadInt32(&w.state)
	switch {
	case state == StateConnected:
		return nil
	case state != StateInit:
		return ErrNotConnected
	}

	w.log(LogLevelInfo, event("connecting to nsqd", "nsqd", w.addr), "(%s) connecting to nsqd", w.addr)

	w.conn = w.newConn()
	w.conn.SetLoggerLevel(w.getLogLevel())
	format := fmt.Sprintf("%3d (%%s)", w.id)
	for index := range w.logger {
		w.conn.SetLoggerForLevel(w.logger[index], LogLevel(index), format)
	}

	_, err := w.conn.ConnectWithContext(ctx)
	if err != nil {
		w.conn.Close()
		w.log(LogLevelError, event("error connecting to nsqd", "nsqd", w.addr, "error", err), "(%s) error connecting to nsqd - %s", w.addr, err)
		return err
	}
	atomic.StoreInt32(&w.state, StateConnected)
	w.closeChan = make(chan int)
	w.wg.Add(1)
	go w.router()

	return nil
}

func (w *Producer) close() {
	if !atomic.CompareAndSwapInt32(&w.state, StateConnected, StateDisconnected) {
		return
	}
	w.conn.Close()
	w.resetStateAfterClose()
}

// resetStateAfterClose returns the producer to StateInit once the router has
// exited, so the next Publish can connect again. It runs in a goroutine so the
// caller is not blocked waiting for the router.
func (w *Producer) resetStateAfterClose() {
	go func() {
		w.wg.Wait()
		atomic.StoreInt32(&w.state, StateInit)
	}()
}

func (w *Producer) router() {
	for {
		select {
		case t := <-w.transactionChan:
			w.transactions = append(w.transactions, t)
			// the connection is shared, so the write is not bound to one caller's ctx
			err := w.conn.WriteCommandWithContext(context.Background(), t.cmd)
			if err != nil {
				w.log(LogLevelError, event("error sending command", "nsqd", w.conn.String(),
					"topic", string(t.cmd.Params[0]),
					"command", string(t.cmd.Name), "error", err), "(%s) sending command - %s", w.conn.String(), err)
				w.close()
			}
			// a response can be awaited indefinitely, so do not hold on to the body
			t.cmd = nil
			if t.written != nil {
				close(t.written)
			}
		case data := <-w.responseChan:
			w.popTransaction(FrameTypeResponse, data)
		case data := <-w.errorChan:
			w.popTransaction(FrameTypeError, data)
		case <-w.closeChan:
			goto exit
		case <-w.exitChan:
			goto exit
		}
	}

exit:
	w.transactionCleanup()
	w.wg.Done()
	w.log(LogLevelInfo, event("exiting router", "nsqd", w.conn.String()), "(%s) exiting router", w.conn.String())
}

func (w *Producer) popTransaction(frameType int32, data []byte) {
	if len(w.transactions) == 0 {
		dataLen := len(data)
		if dataLen > 32 {
			data = data[:32]
		}
		w.log(LogLevelError, event("unexpected response",
			"nsqd", w.conn.String(),
			"frame_type", frameType, "length", dataLen, "data", fmt.Sprintf("0x%x", data)),
			"(%s) unexpected response type=%d len=%d data[:32]=0x%x",
			w.conn.String(), frameType, dataLen, data)
		w.close()
		return
	}
	t := w.transactions[0]
	w.transactions = w.transactions[1:]
	if frameType == FrameTypeError {
		t.Error = ErrProtocol{string(data)}
	}
	t.finish()
}

func (w *Producer) transactionCleanup() {
	// clean up transactions we can easily account for
	for _, t := range w.transactions {
		t.Error = ErrNotConnected
		t.finish()
	}
	w.transactions = w.transactions[:0]

	// spin and free up any writes that might have raced
	// with the cleanup process (blocked on writing
	// to transactionChan)
	for {
		select {
		case t := <-w.transactionChan:
			t.Error = ErrNotConnected
			t.finish()
		default:
			// keep spinning until there are 0 concurrent producers
			if atomic.LoadInt32(&w.concurrentProducers) == 0 {
				return
			}
			// give the runtime a chance to schedule other racing goroutines
			time.Sleep(5 * time.Millisecond)
		}
	}
}

func (w *Producer) log(lvl LogLevel, e logEvent, line string, args ...any) {
	logger, logLvl := w.getLogger(lvl)

	if logger == nil {
		return
	}

	if s, ok := logger.(*slogSink); ok {
		s.emit(logLvl, lvl, e)
		return
	}

	if logLvl.textLevel() > lvl {
		return
	}

	logger.Output(2, fmt.Sprintf("%-4s %3d %s", lvl, w.id, fmt.Sprintf(line, args...)))
}

func (w *Producer) onConnResponse(c *Conn, data []byte) { w.responseChan <- data }
func (w *Producer) onConnError(c *Conn, data []byte)    { w.errorChan <- data }
func (w *Producer) onConnHeartbeat(c *Conn)             {}
func (w *Producer) onConnIOError(c *Conn, err error)    { w.close() }
func (w *Producer) onConnClose(c *Conn) {
	w.guard.Lock()
	defer w.guard.Unlock()
	// The connection can fail during the handshake, before dial records
	// StateConnected, so onConnIOError's call to close is a no-op. Once the
	// router exits, reset the state here as well instead of leaving the
	// producer stuck in StateConnected with no router.
	if atomic.CompareAndSwapInt32(&w.state, StateConnected, StateDisconnected) {
		w.resetStateAfterClose()
	}
	close(w.closeChan)
}

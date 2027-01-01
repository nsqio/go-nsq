package nsq

import (
	"bufio"
	"bytes"
	"compress/flate"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/golang/snappy"
)

// IdentifyResponse represents the metadata
// returned from an IDENTIFY command to nsqd
type IdentifyResponse struct {
	MaxRdyCount  int64 `json:"max_rdy_count"`
	TLSv1        bool  `json:"tls_v1"`
	Deflate      bool  `json:"deflate"`
	Snappy       bool  `json:"snappy"`
	AuthRequired bool  `json:"auth_required"`
}

// AuthResponse represents the metadata
// returned from an AUTH command to nsqd
type AuthResponse struct {
	Identity        string `json:"identity"`
	IdentityUrl     string `json:"identity_url"`
	PermissionCount int64  `json:"permission_count"`
}

type msgResponse struct {
	msg     *Message
	cmd     *Command
	success bool
	backoff bool
}

// Conn represents a connection to nsqd
//
// Conn exposes a set of callbacks for the
// various events that occur on a connection
type Conn struct {
	// 64bit atomic vars need to be first for proper alignment on 32bit platforms
	messagesInFlight int64
	maxRdyCount      int64
	rdyCount         int64
	wantedRdy        int64 // rdyCount is the last one sent, see requestRDY
	lastRdyTimestamp int64
	lastMsgTimestamp int64

	// writeSem serializes commands. It is a channel rather than a mutex so that
	// waiting for it can be abandoned.
	writeSem chan struct{}
	// writeErr is the error of the first failed command write, which may have
	// been partial. Guarded by writeSem.
	writeErr error
	// number of buffered commands, guarded by writeSem
	unflushed int

	config *Config

	conn    *net.TCPConn
	tlsConn *tls.Conn
	addr    string

	delegate ConnDelegate

	// set by Consumer, guarded by its mtx
	state *stateConn

	logger   []logger
	logLvl   LogLevel
	logFmt   []string
	logGuard sync.RWMutex

	r io.Reader
	w io.Writer

	cmdChan         chan *Command
	msgResponseChan chan *msgResponse
	rdyChan         chan struct{} // wantedRdy changed
	exitChan        chan int
	drainReady      chan int

	closeFlag int32
	stopper   sync.Once
	wg        sync.WaitGroup

	readLoopRunning int32
}

const (
	// number of FIN and REQ that can queue without blocking handlers, nsqd
	// redelivers these if the connection breaks
	maxUnsentAnswers = 64
	// flush at least this often, even if more commands are queued
	maxUnflushedCommands = 64
)

// NewConn returns a new Conn instance
func NewConn(addr string, config *Config, delegate ConnDelegate) *Conn {
	if !config.initialized {
		panic("Config must be created with NewConfig()")
	}
	c := &Conn{
		addr: addr,

		config:   config,
		delegate: delegate,

		writeSem: make(chan struct{}, 1),

		maxRdyCount:      2500,
		lastMsgTimestamp: time.Now().UnixNano(),

		cmdChan:         make(chan *Command),
		msgResponseChan: make(chan *msgResponse, maxUnsentAnswers),
		rdyChan:         make(chan struct{}, 1),
		exitChan:        make(chan int),
		drainReady:      make(chan int),

		logger: make([]logger, LogLevelMax+1),
		logFmt: make([]string, LogLevelMax+1),
	}

	if config.Logger != nil {
		c.logLvl = levelUnset
		sink := &slogSink{config.Logger}
		for level := range c.logger {
			c.logger[level] = sink
		}
	}
	return c
}

// SetLogger assigns the logger to use as well as a level.
//
// The format parameter is expected to be a printf compatible string with
// a single %s argument.  This is useful if you want to provide additional
// context to the log messages that the connection will print, the default
// is '(%s)'.
//
// The logger parameter is an interface that requires the following
// method to be implemented (such as the the stdlib log.Logger):
//
//	Output(calldepth int, s string)
//
// Deprecated: set Config.Logger to use log/slog.
func (c *Conn) SetLogger(l logger, lvl LogLevel, format string) {
	c.logGuard.Lock()
	defer c.logGuard.Unlock()

	if format == "" {
		format = "(%s)"
	}
	for level := range c.logger {
		c.logger[level] = l
		c.logFmt[level] = format
	}
	c.logLvl = lvl
}

// SetLoggerForLevel assigns the same logger for specified `level`.
//
// Deprecated: set Config.Logger to use log/slog.
func (c *Conn) SetLoggerForLevel(l logger, lvl LogLevel, format string) {
	c.logGuard.Lock()
	defer c.logGuard.Unlock()

	if format == "" {
		format = "(%s)"
	}
	c.logger[lvl] = l
	c.logFmt[lvl] = format
}

// SetLoggerLevel sets the package logging level.
//
// Deprecated: set the level on the slog.Handler instead. For records written
// with log/slog this level can only filter out more than the handler does; it
// cannot enable a level that the handler has disabled.
func (c *Conn) SetLoggerLevel(lvl LogLevel) {
	c.logGuard.Lock()
	defer c.logGuard.Unlock()

	c.logLvl = lvl
}

func (c *Conn) getLogger(lvl LogLevel) (logger, LogLevel, string) {
	c.logGuard.RLock()
	defer c.logGuard.RUnlock()

	return c.logger[lvl], c.logLvl, c.logFmt[lvl]
}

func (c *Conn) getLogLevel() LogLevel {
	c.logGuard.RLock()
	defer c.logGuard.RUnlock()

	return c.logLvl
}

// Connect calls [Conn.ConnectWithContext] with [context.Background].
func (c *Conn) Connect() (*IdentifyResponse, error) {
	return c.ConnectWithContext(context.Background())
}

// ConnectWithContext dials and bootstraps the nsqd connection
// (including IDENTIFY) and returns the IdentifyResponse
//
// The attempt is abandoned, and an error wrapping ctx.Err() returned, if ctx is
// done before the connection is established. ctx has no effect on the
// connection after that.
func (c *Conn) ConnectWithContext(ctx context.Context) (resp *IdentifyResponse, err error) {
	dialer := &net.Dialer{
		LocalAddr: c.config.LocalAddr,
		Timeout:   c.config.DialTimeout,
	}

	conn, err := dialer.DialContext(ctx, "tcp", c.addr)
	if err != nil {
		return nil, err
	}
	c.conn = conn.(*net.TCPConn)
	c.writeErr = nil
	c.unflushed = 0
	c.r = conn
	c.w = conn

	// The read and write loops that normally close the connection are only
	// started once the handshake has succeeded, so make sure a failed
	// Connect does not leak the socket.
	connected := false
	defer func() {
		if !connected {
			c.conn.Close()
		}
	}()

	// closing the socket unblocks any read or write pending in the handshake
	stopAbort := context.AfterFunc(ctx, func() { conn.Close() })
	defer func() {
		stopAbort()
		if err != nil && ctx.Err() != nil {
			err = fmt.Errorf("[%s] connect abandoned - %w", c.addr, ctx.Err())
		}
	}()

	_, err = c.Write(MagicV2)
	if err != nil {
		c.Close()
		return nil, fmt.Errorf("[%s] failed to write magic - %s", c.addr, err)
	}

	resp, err = c.identify()
	if err != nil {
		return nil, err
	}

	if resp != nil && resp.AuthRequired {
		if c.config.AuthSecret == "" {
			c.log(LogLevelError, event("auth required"), "Auth Required")
			return nil, errors.New("Auth Required")
		}
		err := c.auth(c.config.AuthSecret)
		if err != nil {
			c.log(LogLevelError, event("auth failed", "error", err), "Auth Failed %s", err)
			return nil, err
		}
	}

	// false means that the socket is being closed
	if !stopAbort() {
		return nil, ctx.Err()
	}

	c.wg.Add(2)
	atomic.StoreInt32(&c.readLoopRunning, 1)
	go c.readLoop()
	go c.writeLoop()
	connected = true
	return resp, nil
}

// Close idempotently initiates connection close
func (c *Conn) Close() error {
	atomic.StoreInt32(&c.closeFlag, 1)
	if c.conn != nil && atomic.LoadInt64(&c.messagesInFlight) == 0 {
		return c.conn.CloseRead()
	}
	return nil
}

// IsClosing indicates whether or not the
// connection is currently in the processing of
// gracefully closing
func (c *Conn) IsClosing() bool {
	return atomic.LoadInt32(&c.closeFlag) == 1
}

// RDY returns the current RDY count
func (c *Conn) RDY() int64 {
	return atomic.LoadInt64(&c.rdyCount)
}

// LastRDY returns the previously set RDY count
func (c *Conn) LastRDY() int64 {
	return atomic.LoadInt64(&c.rdyCount)
}

// SetRDY stores the specified RDY count
func (c *Conn) SetRDY(rdy int64) {
	atomic.StoreInt64(&c.rdyCount, rdy)
	if rdy > 0 {
		atomic.StoreInt64(&c.lastRdyTimestamp, time.Now().UnixNano())
	}
}

// requestRDY makes writeLoop send a RDY count, without blocking. If it's
// called again before that, only the last count is sent.
func (c *Conn) requestRDY(count int64) {
	atomic.StoreInt64(&c.wantedRdy, count)
	select {
	case c.rdyChan <- struct{}{}:
	default:
	}
}

// sendRDY sends the last requested RDY count, if it changed. Only writeLoop
// calls it.
func (c *Conn) sendRDY() error {
	count := atomic.LoadInt64(&c.wantedRdy)
	if count == c.RDY() || c.IsClosing() {
		return nil
	}
	c.SetRDY(count)
	c.log(LogLevelDebug, event("sending RDY", "rdy", count), "sending RDY %d", count)
	return c.bufferCommand(Ready(int(count)))
}

// MaxRDY returns the nsqd negotiated maximum
// RDY count that it will accept for this connection
func (c *Conn) MaxRDY() int64 {
	return c.maxRdyCount
}

// LastRdyTime returns the time of the last non-zero RDY
// update for this connection
func (c *Conn) LastRdyTime() time.Time {
	return time.Unix(0, atomic.LoadInt64(&c.lastRdyTimestamp))
}

// LastMessageTime returns a time.Time representing
// the time at which the last message was received
func (c *Conn) LastMessageTime() time.Time {
	return time.Unix(0, atomic.LoadInt64(&c.lastMsgTimestamp))
}

// RemoteAddr returns the configured destination nsqd address
func (c *Conn) RemoteAddr() net.Addr {
	return c.conn.RemoteAddr()
}

// String returns the fully-qualified address
func (c *Conn) String() string {
	return c.addr
}

// Read performs a deadlined read on the underlying TCP connection
func (c *Conn) Read(p []byte) (int, error) {
	c.conn.SetReadDeadline(time.Now().Add(c.config.ReadTimeout))
	return c.r.Read(p)
}

// Write performs a deadlined write on the underlying TCP connection
func (c *Conn) Write(p []byte) (int, error) {
	c.conn.SetWriteDeadline(time.Now().Add(c.config.WriteTimeout))
	return c.w.Write(p)
}

// WriteCommand calls [Conn.WriteCommandWithContext] with [context.Background].
func (c *Conn) WriteCommand(cmd *Command) error {
	return c.WriteCommandWithContext(context.Background(), cmd)
}

// WriteCommandWithContext is a goroutine safe method to write a Command
// to this connection, and flush.
//
// ctx bounds only how long the caller waits. The write itself is bounded by
// Config.WriteTimeout, and failing to complete it closes the connection. No
// further commands are written after a failed one, as `nsqd` would read them as
// part of a partially written command.
//
// If ctx is done before the write starts, including while waiting for another
// write to finish, nothing is written and ctx.Err() is returned.
//
// If ctx is done during the write, ctx.Err() is returned and the write carries
// on, so the command may still reach `nsqd`. A failure of that write is reported
// only to the delegate. cmd may be reused as soon as this method returns.
func (c *Conn) WriteCommandWithContext(ctx context.Context, cmd *Command) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case c.writeSem <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	// select picks at random when the semaphore and ctx are both ready
	if err := ctx.Err(); err != nil {
		<-c.writeSem
		return err
	}

	if ctx.Done() == nil {
		return c.writeAndRelease(cmd, true)
	}

	// the write may outlive this call, so it needs its own copy
	cmd = cmd.clone()
	result := make(chan error, 1)
	go func() { result <- c.writeAndRelease(cmd, true) }()

	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// bufferCommand writes cmd without flushing it, up to maxUnflushedCommands
func (c *Conn) bufferCommand(cmd *Command) error {
	c.writeSem <- struct{}{}
	return c.writeAndRelease(cmd, false)
}

// flushCommands flushes what bufferCommand wrote
func (c *Conn) flushCommands() error {
	c.writeSem <- struct{}{}
	return c.writeAndRelease(nil, true)
}

// writeAndRelease writes cmd, releases writeSem and reports any error to the
// delegate. The caller must hold writeSem.
func (c *Conn) writeAndRelease(cmd *Command, flush bool) error {
	var err error
	if c.writeErr != nil {
		err = fmt.Errorf("connection broken by an earlier write - %w", c.writeErr)
	} else if err = c.writeCommand(cmd, flush); err != nil {
		c.writeErr = err
		// so that readLoop notices too, even if nothing else is written
		c.conn.Close()
	}
	<-c.writeSem
	if err != nil {
		c.log(LogLevelError, event("IO error", "error", err), "IO error - %s", err)
		c.delegate.OnIOError(c, err)
	}
	return err
}

// writeCommand writes cmd (if any), and flushes when asked to or when there
// are maxUnflushedCommands. The caller must hold writeSem.
func (c *Conn) writeCommand(cmd *Command, flush bool) error {
	c.conn.SetWriteDeadline(time.Now().Add(c.config.WriteTimeout))
	if cmd != nil {
		// not c.Write, that extends the deadline for each part of cmd
		if _, err := cmd.WriteTo(c.w); err != nil {
			return err
		}
		c.unflushed++
	}
	if c.unflushed == 0 || (!flush && c.unflushed < maxUnflushedCommands) {
		return nil
	}
	c.unflushed = 0
	return c.Flush()
}

type flusher interface {
	Flush() error
}

// Flush writes all buffered data to the underlying TCP connection
func (c *Conn) Flush() error {
	if f, ok := c.w.(flusher); ok {
		return f.Flush()
	}
	return nil
}

func (c *Conn) identify() (*IdentifyResponse, error) {
	ci := make(map[string]interface{})
	ci["client_id"] = c.config.ClientID
	ci["hostname"] = c.config.Hostname
	ci["user_agent"] = c.config.UserAgent
	ci["short_id"] = c.config.ClientID // deprecated
	ci["long_id"] = c.config.Hostname  // deprecated
	ci["tls_v1"] = c.config.TlsV1
	ci["deflate"] = c.config.Deflate
	ci["deflate_level"] = c.config.DeflateLevel
	ci["snappy"] = c.config.Snappy
	ci["feature_negotiation"] = true
	if c.config.HeartbeatInterval == -1 {
		ci["heartbeat_interval"] = -1
	} else {
		ci["heartbeat_interval"] = int64(c.config.HeartbeatInterval / time.Millisecond)
	}
	ci["sample_rate"] = c.config.SampleRate
	ci["output_buffer_size"] = c.config.OutputBufferSize
	if c.config.OutputBufferTimeout == -1 {
		ci["output_buffer_timeout"] = -1
	} else {
		ci["output_buffer_timeout"] = int64(c.config.OutputBufferTimeout / time.Millisecond)
	}
	ci["msg_timeout"] = int64(c.config.MsgTimeout / time.Millisecond)
	ci["topology_region"] = c.config.TopologyRegion
	ci["topology_zone"] = c.config.TopologyZone
	cmd, err := Identify(ci)
	if err != nil {
		return nil, ErrIdentify{err.Error()}
	}

	err = c.WriteCommandWithContext(context.Background(), cmd)
	if err != nil {
		return nil, ErrIdentify{err.Error()}
	}

	frameType, data, err := ReadUnpackedResponse(c, c.config.MaxMsgSize)
	if err != nil {
		return nil, ErrIdentify{err.Error()}
	}

	if frameType == FrameTypeError {
		return nil, ErrIdentify{string(data)}
	}

	// check to see if the server was able to respond w/ capabilities
	// i.e. it was a JSON response
	if len(data) == 0 || data[0] != '{' {
		return nil, nil
	}

	resp := &IdentifyResponse{}
	err = json.Unmarshal(data, resp)
	if err != nil {
		return nil, ErrIdentify{err.Error()}
	}

	c.log(LogLevelDebug, event("IDENTIFY response", "response", resp), "IDENTIFY response: %+v", resp)

	c.maxRdyCount = resp.MaxRdyCount

	if resp.TLSv1 {
		c.log(LogLevelInfo, event("upgrading to TLS"), "upgrading to TLS")
		err := c.upgradeTLS(c.config.TlsConfig)
		if err != nil {
			return nil, ErrIdentify{err.Error()}
		}
	}

	if resp.Deflate {
		c.log(LogLevelInfo, event("upgrading to Deflate"), "upgrading to Deflate")
		err := c.upgradeDeflate(c.config.DeflateLevel)
		if err != nil {
			return nil, ErrIdentify{err.Error()}
		}
	}

	if resp.Snappy {
		c.log(LogLevelInfo, event("upgrading to Snappy"), "upgrading to Snappy")
		err := c.upgradeSnappy()
		if err != nil {
			return nil, ErrIdentify{err.Error()}
		}
	}

	// now that connection is bootstrapped, enable read buffering
	// (and write buffering if it's not already capable of Flush())
	c.r = bufio.NewReader(c.r)
	if _, ok := c.w.(flusher); !ok {
		c.w = bufio.NewWriter(c.w)
	}

	return resp, nil
}

func (c *Conn) upgradeTLS(tlsConf *tls.Config) error {
	host, _, err := net.SplitHostPort(c.addr)
	if err != nil {
		return err
	}

	// create a local copy of the config to set ServerName for this connection
	conf := &tls.Config{}
	if tlsConf != nil {
		conf = tlsConf.Clone()
	}
	conf.ServerName = host

	c.tlsConn = tls.Client(c.conn, conf)
	err = c.tlsConn.Handshake()
	if err != nil {
		return err
	}
	c.r = c.tlsConn
	c.w = c.tlsConn
	frameType, data, err := ReadUnpackedResponse(c, c.config.MaxMsgSize)
	if err != nil {
		return err
	}
	if frameType != FrameTypeResponse || !bytes.Equal(data, []byte("OK")) {
		return errors.New("invalid response from TLS upgrade")
	}
	return nil
}

func (c *Conn) upgradeDeflate(level int) error {
	conn := net.Conn(c.conn)
	if c.tlsConn != nil {
		conn = c.tlsConn
	}
	fw, _ := flate.NewWriter(conn, level)
	c.r = flate.NewReader(conn)
	c.w = fw
	frameType, data, err := ReadUnpackedResponse(c, c.config.MaxMsgSize)
	if err != nil {
		return err
	}
	if frameType != FrameTypeResponse || !bytes.Equal(data, []byte("OK")) {
		return errors.New("invalid response from Deflate upgrade")
	}
	return nil
}

func (c *Conn) upgradeSnappy() error {
	conn := net.Conn(c.conn)
	if c.tlsConn != nil {
		conn = c.tlsConn
	}
	c.r = snappy.NewReader(conn)
	c.w = snappy.NewBufferedWriter(conn)
	frameType, data, err := ReadUnpackedResponse(c, c.config.MaxMsgSize)
	if err != nil {
		return err
	}
	if frameType != FrameTypeResponse || !bytes.Equal(data, []byte("OK")) {
		return errors.New("invalid response from Snappy upgrade")
	}
	return nil
}

func (c *Conn) auth(secret string) error {
	cmd, err := Auth(secret)
	if err != nil {
		return err
	}

	err = c.WriteCommandWithContext(context.Background(), cmd)
	if err != nil {
		return err
	}

	frameType, data, err := ReadUnpackedResponse(c, c.config.MaxMsgSize)
	if err != nil {
		return err
	}

	if frameType == FrameTypeError {
		return errors.New("Error authenticating " + string(data))
	}

	resp := &AuthResponse{}
	err = json.Unmarshal(data, resp)
	if err != nil {
		return err
	}

	c.log(LogLevelInfo, event("auth accepted",
		"identity", resp.Identity, "identity_url", resp.IdentityUrl, "permission_count", resp.PermissionCount),
		"Auth accepted. Identity: %q %s Permissions: %d",
		resp.Identity, resp.IdentityUrl, resp.PermissionCount)

	return nil
}

func (c *Conn) readLoop() {
	delegate := &connMessageDelegate{c}
	for {
		if atomic.LoadInt32(&c.closeFlag) == 1 {
			goto exit
		}

		frameType, data, err := ReadUnpackedResponse(c, c.config.MaxMsgSize)
		if err != nil {
			if err == io.EOF && atomic.LoadInt32(&c.closeFlag) == 1 {
				goto exit
			}
			if !strings.Contains(err.Error(), "use of closed network connection") {
				c.log(LogLevelError, event("IO error", "error", err), "IO error - %s", err)
				c.delegate.OnIOError(c, err)
			}
			goto exit
		}

		if frameType == FrameTypeResponse && bytes.Equal(data, []byte("_heartbeat_")) {
			c.log(LogLevelDebug, event("heartbeat received"), "heartbeat received")
			c.delegate.OnHeartbeat(c)
			err := c.WriteCommandWithContext(context.Background(), Nop())
			if err != nil {
				c.log(LogLevelError, event("IO error", "error", err), "IO error - %s", err)
				c.delegate.OnIOError(c, err)
				goto exit
			}
			continue
		}

		switch frameType {
		case FrameTypeResponse:
			c.delegate.OnResponse(c, data)
		case FrameTypeMessage:
			msg, err := DecodeMessage(data)
			if err != nil {
				c.log(LogLevelError, event("IO error", "error", err), "IO error - %s", err)
				c.delegate.OnIOError(c, err)
				goto exit
			}
			msg.Delegate = delegate
			msg.NSQDAddress = c.String()

			atomic.AddInt64(&c.messagesInFlight, 1)
			atomic.StoreInt64(&c.lastMsgTimestamp, time.Now().UnixNano())

			c.delegate.OnMessage(c, msg)
		case FrameTypeError:
			c.log(LogLevelError, event("protocol error", "data", string(data)), "protocol error - %s", data)
			c.delegate.OnError(c, data)
		default:
			c.log(LogLevelError, event("IO error", "error", err), "IO error - %s", err)
			c.delegate.OnIOError(c, fmt.Errorf("unknown frame type %d", frameType))
		}
	}

exit:
	atomic.StoreInt32(&c.readLoopRunning, 0)
	// start the connection close
	messagesInFlight := atomic.LoadInt64(&c.messagesInFlight)
	if messagesInFlight == 0 {
		// if we exited readLoop with no messages in flight
		// we need to explicitly trigger the close because
		// writeLoop won't
		c.close()
	} else {
		c.log(LogLevelWarning, event("delaying close, messages outstanding", "messages_in_flight", messagesInFlight), "delaying close, %d outstanding messages", messagesInFlight)
	}
	c.log(LogLevelInfo, event("readLoop exiting"), "readLoop exiting")
	c.wg.Done()
}

// writeLoop sends the commands that can't block their caller (RDY, TOUCH, FIN
// and REQ). It only flushes when no more FIN or REQ are queued, because a
// write to the socket for each one is expensive.
func (c *Conn) writeLoop() {
	broken := false // a write failed
	for {
		var err error
		last := false // no other messages in flight

		select {
		case <-c.exitChan:
			c.log(LogLevelInfo, event("breaking out of writeLoop"), "breaking out of writeLoop")
			// Indicate drainReady because we will not pull any more off msgResponseChan
			close(c.drainReady)
			if !broken {
				// there can still be FIN or REQ in the buffer, that we meant
				// to send with the next one
				c.flushCommands()
			}
			goto exit
		case cmd := <-c.cmdChan:
			err = c.bufferCommand(cmd)
		case <-c.rdyChan:
			err = c.sendRDY()
		case resp := <-c.msgResponseChan:
			// Decrement this here so it is correct even if we can't respond to nsqd
			last = atomic.AddInt64(&c.messagesInFlight, -1) == 0

			c.reportAnswer(resp)
			// RDY has to go before FIN or REQ, otherwise nsqd can send another
			// message first (only if it changed, without a Consumer we never
			// send RDY)
			select {
			case <-c.rdyChan:
				err = c.sendRDY()
			default:
			}
			if err == nil {
				err = c.bufferCommand(resp.cmd)
			}
		}

		if err == nil && len(c.msgResponseChan) == 0 {
			err = c.flushCommands()
		}
		if err != nil {
			broken = true
			c.log(LogLevelError, event("error sending commands", "error", err), "error sending commands - %s", err)
		}
		if err != nil || (last && c.IsClosing()) {
			c.close()
		}
	}

exit:
	c.log(LogLevelInfo, event("writeLoop exiting"), "writeLoop exiting")
	c.wg.Done()
}

// reportAnswer calls the delegate for a FIN or REQ
func (c *Conn) reportAnswer(resp *msgResponse) {
	if resp.success {
		if c.logEnabled(LogLevelDebug) {
			c.log(LogLevelDebug, event("FIN", "msg_id", string(resp.msg.ID[:])), "FIN %s", resp.msg.ID)
		}
		c.delegate.OnMessageFinished(c, resp.msg)
		c.delegate.OnResume(c)
		return
	}

	if c.logEnabled(LogLevelDebug) {
		c.log(LogLevelDebug, event("REQ", "msg_id", string(resp.msg.ID[:])), "REQ %s", resp.msg.ID)
	}
	c.delegate.OnMessageRequeued(c, resp.msg)
	if resp.backoff {
		c.delegate.OnBackoff(c)
	} else {
		c.delegate.OnContinue(c)
	}
}

func (c *Conn) close() {
	// a "clean" connection close is orchestrated as follows:
	//
	//     1. CLOSE cmd sent to nsqd
	//     2. CLOSE_WAIT response received from nsqd
	//     3. set c.closeFlag
	//     4. readLoop() exits
	//         a. if messages-in-flight > 0 delay close()
	//             i. writeLoop() continues receiving on c.msgResponseChan chan
	//                 x. when messages-in-flight == 0 call close()
	//         b. else call close() immediately
	//     5. c.exitChan close
	//         a. writeLoop() exits
	//             i. c.drainReady close
	//     6a. launch cleanup() goroutine (we're racing with intraprocess
	//        routed messages, see comments below)
	//         a. wait on c.drainReady
	//         b. loop and receive on c.msgResponseChan chan
	//            until messages-in-flight == 0
	//            i. ensure that readLoop has exited
	//     6b. launch waitForCleanup() goroutine
	//         b. wait on waitgroup (covers readLoop() and writeLoop()
	//            and cleanup goroutine)
	//         c. underlying TCP connection close
	//         d. trigger Delegate OnClose()
	//
	c.stopper.Do(func() {
		c.log(LogLevelInfo, event("beginning close"), "beginning close")
		close(c.exitChan)
		c.conn.CloseRead()

		c.wg.Add(1)
		go c.cleanup()

		go c.waitForCleanup()
	})
}

func (c *Conn) cleanup() {
	<-c.drainReady
	ticker := time.NewTicker(100 * time.Millisecond)
	lastWarning := time.Now()
	// writeLoop has exited, drain any remaining in flight messages
	for {
		// we're racing with readLoop which potentially has a message
		// for handling so infinitely loop until messagesInFlight == 0
		// and readLoop has exited
		var msgsInFlight int64
		select {
		case <-c.msgResponseChan:
			msgsInFlight = atomic.AddInt64(&c.messagesInFlight, -1)
		case <-ticker.C:
			msgsInFlight = atomic.LoadInt64(&c.messagesInFlight)
		}
		if msgsInFlight > 0 {
			if time.Since(lastWarning) > time.Second {
				c.log(LogLevelWarning, event("draining, waiting for messages in flight", "messages_in_flight", msgsInFlight), "draining... waiting for %d messages in flight", msgsInFlight)
				lastWarning = time.Now()
			}
			continue
		}
		// until the readLoop has exited we cannot be sure that there
		// still won't be a race
		if atomic.LoadInt32(&c.readLoopRunning) == 1 {
			if time.Since(lastWarning) > time.Second {
				c.log(LogLevelWarning, event("draining, readLoop still running"), "draining... readLoop still running")
				lastWarning = time.Now()
			}
			continue
		}
		goto exit
	}

exit:
	ticker.Stop()
	c.log(LogLevelInfo, event("finished draining, cleanup exiting"), "finished draining, cleanup exiting")
	c.wg.Done()
}

func (c *Conn) waitForCleanup() {
	// this blocks until readLoop and writeLoop
	// (and cleanup goroutine above) have exited
	c.wg.Wait()
	c.conn.CloseWrite()
	c.log(LogLevelInfo, event("clean close complete"), "clean close complete")
	c.delegate.OnClose(c)
}

func (c *Conn) onMessageFinish(m *Message) {
	c.msgResponseChan <- &msgResponse{msg: m, cmd: Finish(m.ID), success: true}
}

func (c *Conn) onMessageRequeue(m *Message, delay time.Duration, backoff bool) {
	if delay == -1 {
		// linear delay
		delay = c.config.DefaultRequeueDelay * time.Duration(m.Attempts)
		// bound the requeueDelay to configured max
		if delay > c.config.MaxRequeueDelay {
			delay = c.config.MaxRequeueDelay
		}
	}
	c.msgResponseChan <- &msgResponse{msg: m, cmd: Requeue(m.ID, delay), success: false, backoff: backoff}
}

func (c *Conn) onMessageTouch(m *Message) {
	select {
	case c.cmdChan <- Touch(m.ID):
	case <-c.exitChan:
	}
}

func (c *Conn) logEnabled(lvl LogLevel) bool {
	logger, logLvl, _ := c.getLogger(lvl)
	return logEnabled(logger, logLvl, lvl)
}

func (c *Conn) log(lvl LogLevel, e logEvent, line string, args ...any) {
	logger, logLvl, logFmt := c.getLogger(lvl)

	if logger == nil {
		return
	}

	if s, ok := logger.(*slogSink); ok {
		s.emit(logLvl, lvl, e, "nsqd", c.String())
		return
	}

	if logLvl.textLevel() > lvl {
		return
	}

	logger.Output(2, fmt.Sprintf("%-4s %s %s", lvl,
		fmt.Sprintf(logFmt, c.String()),
		fmt.Sprintf(line, args...)))
}

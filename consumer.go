package nsq

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Handler is the message processing interface for Consumer
//
// Implement this interface for handlers that return whether or not message
// processing completed successfully.
//
// When the return value is nil Consumer will automatically handle FINishing.
//
// When the returned value is non-nil Consumer will automatically handle REQueing.
type Handler interface {
	HandleMessage(message *Message) error
}

// HandlerFunc is a convenience type to avoid having to declare a struct
// to implement the Handler interface, it can be used like this:
//
//	consumer.AddHandler(nsq.HandlerFunc(func(m *Message) error {
//		// handle the message
//	}))
type HandlerFunc func(message *Message) error

// HandleMessage implements the Handler interface
func (h HandlerFunc) HandleMessage(m *Message) error {
	return h(m)
}

// DiscoveryFilter is an interface accepted by `SetBehaviorDelegate()`
// for filtering the nsqds returned from discovery via nsqlookupd
type DiscoveryFilter interface {
	Filter([]string) []string
}

// FailedMessageLogger is an interface that can be implemented by handlers that wish
// to receive a callback when a message is deemed "failed" (i.e. the number of attempts
// exceeded the Consumer specified MaxAttemptCount)
type FailedMessageLogger interface {
	LogFailedMessage(message *Message)
}

// ConsumerStats represents a snapshot of the state of a Consumer's connections and the messages
// it has seen
type ConsumerStats struct {
	MessagesReceived uint64
	MessagesFinished uint64
	MessagesRequeued uint64
	Connections      int
}

var instCount int64

var errConsumerStopped = errors.New("consumer stopped")

// Consumer is a high-level type to consume from NSQ.
//
// A Consumer instance is supplied a Handler that will be executed
// concurrently via goroutines to handle processing the stream of messages
// consumed from the specified topic/channel. See: Handler/HandlerFunc
// for details on implementing the interface to create handlers.
//
// If configured, it will poll nsqlookupd instances and handle connection (and
// reconnection) to any discovered nsqds.
type Consumer struct {
	// 64bit atomic vars need to be first for proper alignment on 32bit platforms
	messagesReceived uint64
	messagesFinished uint64
	messagesRequeued uint64

	mtx sync.RWMutex

	// decides RDY, backoff, and when to stop. guarded by mtx, see updateState
	state *consumerState

	logger   []logger
	logLvl   LogLevel
	logGuard sync.RWMutex

	behaviorDelegate interface{}

	id      int64
	topic   string
	channel string
	config  Config

	rng *rand.Rand // guarded by mtx

	incomingMessages chan *Message

	pendingConnections map[string]context.CancelFunc // cancels the attempt
	connections        map[string]*Conn
	reconnecting       map[string]bool // addresses with a running reconnectLoop

	nsqdTCPAddrs []string

	// used at connection close to force a possible reconnect
	lookupdRecheckChan chan int
	lookupdHTTPAddrs   []string
	lookupdQueryIndex  int
	lookupdHttpClient  *http.Client

	wg              sync.WaitGroup
	runningHandlers int32
	connectedFlag   int32
	exitHandler     sync.Once

	// done when Stop is called
	stopCtx    context.Context
	cancelStop context.CancelFunc
	// how long Stop waits for handlers
	stopTimeout time.Duration
	// done returnTimeout after Stop, from then on we requeue messages that no
	// handler has started on
	returnTimeout  time.Duration
	returnCtx      context.Context
	returnMessages context.CancelFunc

	// read from this channel to block until consumer is cleanly stopped
	StopChan chan int
	exitChan chan int
}

// NewConsumer creates a new instance of Consumer for the specified topic/channel
//
// The only valid way to create a Config is via NewConfig, using a struct literal will panic.
// After Config is passed into NewConsumer the values are no longer mutable (they are copied).
func NewConsumer(topic string, channel string, config *Config) (*Consumer, error) {
	if err := config.Validate(); err != nil {
		return nil, err
	}

	if !IsValidTopicName(topic) {
		return nil, errors.New("invalid topic name")
	}

	if !IsValidChannelName(channel) {
		return nil, errors.New("invalid channel name")
	}

	r := &Consumer{
		id: atomic.AddInt64(&instCount, 1),

		topic:   topic,
		channel: channel,
		config:  *config,

		logger: make([]logger, LogLevelMax+1),
		logLvl: levelUnset,

		incomingMessages: make(chan *Message),

		pendingConnections: make(map[string]context.CancelFunc),
		connections:        make(map[string]*Conn),
		reconnecting:       make(map[string]bool),

		lookupdRecheckChan: make(chan int, 1),

		rng: rand.New(rand.NewSource(time.Now().UnixNano())),

		StopChan: make(chan int),
		exitChan: make(chan int),

		stopTimeout:   30 * time.Second,
		returnTimeout: 25 * time.Second,
	}
	r.state = newConsumerState(int64(config.MaxInFlight), config.BackoffStrategy, config.MaxBackoffDuration, r.rng)
	r.stopCtx, r.cancelStop = context.WithCancel(context.Background())
	r.returnCtx, r.returnMessages = context.WithCancel(context.Background())

	// Set default logger for all log levels
	if config.Logger != nil {
		l := &slogSink{config.Logger.With("topic", topic, "channel", channel, "consumer_id", r.id)}
		for index := range r.logger {
			r.logger[index] = l
		}
	}

	r.wg.Add(1)
	go r.rdyLoop()
	return r, nil
}

// Stats retrieves the current connection and message statistics for a Consumer
func (r *Consumer) Stats() *ConsumerStats {
	return &ConsumerStats{
		MessagesReceived: atomic.LoadUint64(&r.messagesReceived),
		MessagesFinished: atomic.LoadUint64(&r.messagesFinished),
		MessagesRequeued: atomic.LoadUint64(&r.messagesRequeued),
		Connections:      len(r.conns()),
	}
}

func (r *Consumer) conns() []*Conn {
	r.mtx.RLock()
	conns := make([]*Conn, 0, len(r.connections))
	for _, c := range r.connections {
		conns = append(conns, c)
	}
	r.mtx.RUnlock()
	return conns
}

// SetLogger assigns the logger to use as well as a level
//
// The logger parameter is an interface that requires the following
// method to be implemented (such as the the stdlib log.Logger):
//
//	Output(calldepth int, s string) error
//
// Deprecated: set Config.Logger to use log/slog.
func (r *Consumer) SetLogger(l logger, lvl LogLevel) {
	r.logGuard.Lock()
	defer r.logGuard.Unlock()

	for level := range r.logger {
		r.logger[level] = l
	}
	r.logLvl = lvl
}

// SetLoggerForLevel assigns the same logger for specified `level`.
//
// Deprecated: set Config.Logger to use log/slog.
func (r *Consumer) SetLoggerForLevel(l logger, lvl LogLevel) {
	r.logGuard.Lock()
	defer r.logGuard.Unlock()

	r.logger[lvl] = l
}

// SetLoggerLevel sets the package logging level.
//
// Deprecated: set the level on the slog.Handler instead. For records written
// with log/slog this level can only filter out more than the handler does; it
// cannot enable a level that the handler has disabled.
func (r *Consumer) SetLoggerLevel(lvl LogLevel) {
	r.logGuard.Lock()
	defer r.logGuard.Unlock()

	r.logLvl = lvl
}

func (r *Consumer) getLogger(lvl LogLevel) (logger, LogLevel) {
	r.logGuard.RLock()
	defer r.logGuard.RUnlock()

	return r.logger[lvl], r.logLvl
}

func (r *Consumer) getLogLevel() LogLevel {
	r.logGuard.RLock()
	defer r.logGuard.RUnlock()

	return r.logLvl
}

// SetBehaviorDelegate takes a type implementing one or more
// of the following interfaces that modify the behavior
// of the `Consumer`:
//
//	DiscoveryFilter
func (r *Consumer) SetBehaviorDelegate(cb interface{}) {
	matched := false

	if _, ok := cb.(DiscoveryFilter); ok {
		matched = true
	}

	if !matched {
		panic("behavior delegate does not have any recognized methods")
	}

	r.behaviorDelegate = cb
}

// IsStarved indicates whether any connections for this consumer are blocked on processing
// before being able to receive more messages (ie. RDY count of 0 and not exiting)
func (r *Consumer) IsStarved() bool {
	for _, conn := range r.conns() {
		threshold := int64(float64(conn.RDY()) * 0.85)
		inFlight := atomic.LoadInt64(&conn.messagesInFlight)
		if inFlight >= threshold && inFlight > 0 && !conn.IsClosing() {
			return true
		}
	}
	return false
}

func (r *Consumer) getMaxInFlight() int64 {
	r.mtx.RLock()
	defer r.mtx.RUnlock()
	return r.state.maxInFlight
}

// ChangeMaxInFlight sets a new maximum number of messages this comsumer instance
// will allow in-flight, and updates all existing connections as appropriate.
//
// # For example, ChangeMaxInFlight(0) would pause message flow
//
// If already connected, it updates the reader RDY state for each connection.
func (r *Consumer) ChangeMaxInFlight(maxInFlight int) {
	r.updateState(func(s *consumerState) effects {
		return s.setMaxInFlight(int64(maxInFlight))
	})
}

// set lookupd http client
func (r *Consumer) SetLookupdHttpClient(httpclient *http.Client) {
	r.lookupdHttpClient = httpclient
}

// ConnectToNSQLookupd adds an nsqlookupd address to the list for this Consumer instance.
//
// If it is the first to be added, it initiates an HTTP request to discover nsqd
// producers for the configured topic.
//
// A goroutine is spawned to handle continual polling.
func (r *Consumer) ConnectToNSQLookupd(addr string) error {
	if r.stopCtx.Err() != nil {
		return errConsumerStopped
	}
	if atomic.LoadInt32(&r.runningHandlers) == 0 {
		return errors.New("no handlers")
	}

	parsedAddr, err := buildLookupAddr(addr, r.topic)
	if err != nil {
		return err
	}

	atomic.StoreInt32(&r.connectedFlag, 1)

	r.mtx.Lock()
	// check again with the lock held, so that Stop can't miss wg.Add below
	if r.stopCtx.Err() != nil {
		r.mtx.Unlock()
		return errConsumerStopped
	}
	for _, x := range r.lookupdHTTPAddrs {
		if x == parsedAddr {
			r.mtx.Unlock()
			return nil
		}
	}
	r.lookupdHTTPAddrs = append(r.lookupdHTTPAddrs, parsedAddr)
	if r.lookupdHttpClient == nil {
		transport := &http.Transport{
			DialContext: (&net.Dialer{
				Timeout:   r.config.LookupdPollTimeout,
				KeepAlive: 30 * time.Second,
			}).DialContext,
			ResponseHeaderTimeout: r.config.LookupdPollTimeout,
			MaxIdleConns:          100,
			IdleConnTimeout:       90 * time.Second,
			TLSHandshakeTimeout:   10 * time.Second,
		}
		r.lookupdHttpClient = &http.Client{
			Transport: transport,
			Timeout:   r.config.LookupdPollTimeout,
		}
	}

	numLookupd := len(r.lookupdHTTPAddrs)
	if numLookupd == 1 {
		r.wg.Add(1)
	}
	r.mtx.Unlock()

	// if this is the first one, kick off the go loop
	if numLookupd == 1 {
		r.queryLookupd()
		go r.lookupdLoop()
	}

	return nil
}

// ConnectToNSQLookupds adds multiple nsqlookupd address to the list for this Consumer instance.
//
// If adding the first address it initiates an HTTP request to discover nsqd
// producers for the configured topic.
//
// A goroutine is spawned to handle continual polling.
func (r *Consumer) ConnectToNSQLookupds(addresses []string) error {
	for _, addr := range addresses {
		err := r.ConnectToNSQLookupd(addr)
		if err != nil {
			return err
		}
	}
	return nil
}

// poll all known lookup servers every LookupdPollInterval
func (r *Consumer) lookupdLoop() {
	// add some jitter so that multiple consumers discovering the same topic,
	// when restarted at the same time, dont all connect at once.
	r.mtx.Lock()
	jitter := time.Duration(int64(r.rng.Float64() *
		r.config.LookupdPollJitter * float64(r.config.LookupdPollInterval)))
	r.mtx.Unlock()
	var ticker *time.Ticker

	select {
	case <-time.After(jitter):
	case <-r.stopCtx.Done():
		goto exit
	}

	ticker = time.NewTicker(r.config.LookupdPollInterval)

	for {
		select {
		case <-ticker.C:
			r.queryLookupd()
		case <-r.lookupdRecheckChan:
			r.queryLookupd()
		case <-r.stopCtx.Done():
			goto exit
		}
	}

exit:
	if ticker != nil {
		ticker.Stop()
	}
	r.log(LogLevelInfo, event("exiting lookupdLoop"), "exiting lookupdLoop")
	r.wg.Done()
}

// return the next lookupd endpoint to query
// keeping track of which one was last used
func (r *Consumer) nextLookupdEndpoint() string {
	r.mtx.RLock()
	if r.lookupdQueryIndex >= len(r.lookupdHTTPAddrs) {
		r.lookupdQueryIndex = 0
	}
	addr := r.lookupdHTTPAddrs[r.lookupdQueryIndex]
	num := len(r.lookupdHTTPAddrs)
	r.mtx.RUnlock()
	r.lookupdQueryIndex = (r.lookupdQueryIndex + 1) % num

	return addr
}

type lookupResp struct {
	Channels  []string    `json:"channels"`
	Producers []*peerInfo `json:"producers"`
	Timestamp int64       `json:"timestamp"`
}

type peerInfo struct {
	RemoteAddress    string `json:"remote_address"`
	Hostname         string `json:"hostname"`
	BroadcastAddress string `json:"broadcast_address"`
	TCPPort          int    `json:"tcp_port"`
	HTTPPort         int    `json:"http_port"`
	Version          string `json:"version"`
}

// make an HTTP req to one of the configured nsqlookupd instances to discover
// which nsqd's provide the topic we are consuming.
//
// initiate a connection to any new producers that are identified.
func (r *Consumer) queryLookupd() {
	retries := 0

retry:
	endpoint := r.nextLookupdEndpoint()

	r.log(LogLevelInfo, event("querying nsqlookupd", "lookupd", endpoint), "querying nsqlookupd %s", endpoint)

	var data lookupResp
	headers := make(http.Header)
	if r.config.AuthSecret != "" && r.config.LookupdAuthorization {
		headers.Set("Authorization", fmt.Sprintf("Bearer %s", r.config.AuthSecret))
	}
	err := apiRequestNegotiateV1(r.stopCtx, r.lookupdHttpClient, "GET", endpoint, headers, &data)
	if r.stopCtx.Err() != nil {
		return
	}
	if err != nil {
		r.log(LogLevelError, event("error querying nsqlookupd", "lookupd", endpoint, "error", err), "error querying nsqlookupd (%s) - %s", endpoint, err)
		retries++
		if retries < 3 {
			r.log(LogLevelInfo, event("retrying with next nsqlookupd"), "retrying with next nsqlookupd")
			goto retry
		}
		return
	}

	var nsqdAddrs []string
	for _, producer := range data.Producers {
		broadcastAddress := producer.BroadcastAddress
		port := producer.TCPPort
		joined := net.JoinHostPort(broadcastAddress, strconv.Itoa(port))
		nsqdAddrs = append(nsqdAddrs, joined)
	}
	// apply filter
	if discoveryFilter, ok := r.behaviorDelegate.(DiscoveryFilter); ok {
		nsqdAddrs = discoveryFilter.Filter(nsqdAddrs)
	}
	for _, addr := range nsqdAddrs {
		err = r.ConnectToNSQD(addr)
		if r.stopCtx.Err() != nil {
			return
		}
		if err != nil && err != ErrAlreadyConnected {
			r.log(LogLevelError, event("error connecting to nsqd", "nsqd", addr, "error", err), "(%s) error connecting to nsqd - %s", addr, err)
			continue
		}
	}
}

// ConnectToNSQDs takes multiple nsqd addresses to connect directly to.
//
// It is recommended to use ConnectToNSQLookupd so that topics are discovered
// automatically.  This method is useful when you want to connect to local instance.
func (r *Consumer) ConnectToNSQDs(addresses []string) error {
	for _, addr := range addresses {
		err := r.ConnectToNSQD(addr)
		if err != nil {
			return err
		}
	}
	return nil
}

// ConnectToNSQD takes a nsqd address to connect directly to.
//
// It is recommended to use ConnectToNSQLookupd so that topics are discovered
// automatically.  This method is useful when you want to connect to a single, local,
// instance.
func (r *Consumer) ConnectToNSQD(addr string) error {
	if r.stopCtx.Err() != nil {
		return errConsumerStopped
	}

	if atomic.LoadInt32(&r.runningHandlers) == 0 {
		return errors.New("no handlers")
	}

	atomic.StoreInt32(&r.connectedFlag, 1)

	conn := NewConn(addr, &r.config, &consumerConnDelegate{r})
	conn.SetLoggerLevel(r.getLogLevel())
	format := fmt.Sprintf("%3d [%s/%s] (%%s)", r.id, r.topic, r.channel)
	for index := range r.logger {
		conn.SetLoggerForLevel(r.logger[index], LogLevel(index), format)
	}
	r.mtx.Lock()
	_, pendingOk := r.pendingConnections[addr]
	_, ok := r.connections[addr]
	if ok || pendingOk {
		r.mtx.Unlock()
		return ErrAlreadyConnected
	}
	ctx, cancel := context.WithCancel(r.stopCtx)
	defer cancel()
	r.pendingConnections[addr] = cancel
	if idx := indexOf(addr, r.nsqdTCPAddrs); idx == -1 {
		r.nsqdTCPAddrs = append(r.nsqdTCPAddrs, addr)
	}
	r.mtx.Unlock()

	r.log(LogLevelInfo, event("connecting to nsqd", "nsqd", addr), "(%s) connecting to nsqd", addr)

	cleanupConnection := func() {
		r.mtx.Lock()
		delete(r.pendingConnections, addr)
		r.mtx.Unlock()
		conn.Close()
	}

	resp, err := conn.ConnectWithContext(ctx)
	if err != nil {
		cleanupConnection()
		return err
	}

	if resp != nil {
		if resp.MaxRdyCount < r.getMaxInFlight() {
			r.log(LogLevelWarning, event("max RDY count less than consumer max in flight, truncation possible",
				"nsqd", conn.String(),
				"max_rdy_count", resp.MaxRdyCount, "max_in_flight", r.getMaxInFlight()),
				"(%s) max RDY count %d < consumer max in flight %d, truncation possible",
				conn.String(), resp.MaxRdyCount, r.getMaxInFlight())
		}
	}

	cmd := Subscribe(r.topic, r.channel)
	err = conn.WriteCommandWithContext(context.Background(), cmd)
	if err != nil {
		cleanupConnection()
		return fmt.Errorf("[%s] failed to subscribe to %s:%s - %s",
			conn, r.topic, r.channel, err.Error())
	}

	r.updateState(func(s *consumerState) (e effects) {
		delete(r.pendingConnections, addr)
		// Stop or DisconnectFromNSQD was called
		if err = ctx.Err(); err != nil {
			return effects{}
		}
		// it's already running so it could have failed, but that's not an
		// error because onConnClose reconnects
		if conn.IsClosing() {
			return effects{}
		}
		conn.state, e = s.opened(conn.MaxRDY())
		conn.state.conn = conn
		r.connections[addr] = conn
		return e
	})
	if err != nil {
		conn.Close()
		return fmt.Errorf("[%s] connect abandoned - %w", conn, err)
	}

	return nil
}

func indexOf(n string, h []string) int {
	for i, a := range h {
		if n == a {
			return i
		}
	}
	return -1
}

// DisconnectFromNSQD closes the connection to and removes the specified
// `nsqd` address from the list
func (r *Consumer) DisconnectFromNSQD(addr string) error {
	var err error
	r.updateState(func(s *consumerState) effects {
		idx := indexOf(addr, r.nsqdTCPAddrs)
		if idx == -1 {
			err = ErrNotConnected
			return effects{}
		}

		// slice delete
		r.nsqdTCPAddrs = append(r.nsqdTCPAddrs[:idx], r.nsqdTCPAddrs[idx+1:]...)

		if conn, ok := r.connections[addr]; ok {
			conn.Close()
			return s.startedClosing(conn.state)
		}
		if cancel, ok := r.pendingConnections[addr]; ok {
			cancel()
		}
		return effects{}
	})
	return err
}

// DisconnectFromNSQLookupd removes the specified `nsqlookupd` address
// from the list used for periodic discovery.
func (r *Consumer) DisconnectFromNSQLookupd(addr string) error {
	parsedAddr, err := buildLookupAddr(addr, r.topic)
	if err != nil {
		return err
	}

	r.mtx.Lock()
	defer r.mtx.Unlock()

	idx := indexOf(parsedAddr, r.lookupdHTTPAddrs)
	if idx == -1 {
		return ErrNotConnected
	}

	if len(r.lookupdHTTPAddrs) == 1 {
		return fmt.Errorf("cannot disconnect from only remaining nsqlookupd HTTP address %s", addr)
	}

	r.lookupdHTTPAddrs = append(r.lookupdHTTPAddrs[:idx], r.lookupdHTTPAddrs[idx+1:]...)

	return nil
}

func (r *Consumer) onConnMessage(c *Conn, msg *Message) {
	atomic.AddUint64(&r.messagesReceived, 1)
	select {
	case r.incomingMessages <- msg:
	case <-r.returnCtx.Done():
		msg.RequeueWithoutBackoff(0)
	}
}

func (r *Consumer) onConnMessageFinished(c *Conn, msg *Message) {
	atomic.AddUint64(&r.messagesFinished, 1)
}

func (r *Consumer) onConnMessageRequeued(c *Conn, msg *Message) {
	atomic.AddUint64(&r.messagesRequeued, 1)
}

func (r *Consumer) onConnBackoff(c *Conn) {
	r.onAnswer(messageFailed)
}

func (r *Consumer) onConnContinue(c *Conn) {
	r.onAnswer(messageRequeued)
}

func (r *Consumer) onConnResume(c *Conn) {
	r.onAnswer(messageSucceeded)
}

func (r *Consumer) onAnswer(ev stateEvent) {
	r.updateState(func(s *consumerState) effects {
		return s.handle(ev)
	})
}

func (r *Consumer) onConnResponse(c *Conn, data []byte) {
	switch {
	case bytes.Equal(data, []byte("CLOSE_WAIT")):
		// server is ready for us to close (it ack'd our StartClose)
		// we can assume we will not receive any more messages over this channel
		// (but we can still write back responses)
		r.log(LogLevelInfo, event("received CLOSE_WAIT from nsqd", "nsqd", c.String()), "(%s) received CLOSE_WAIT from nsqd", c.String())
		r.startClosing(c)
	}
}

func (r *Consumer) onConnError(c *Conn, data []byte) {}

func (r *Consumer) onConnHeartbeat(c *Conn) {}

func (r *Consumer) onConnIOError(c *Conn, err error) {
	r.startClosing(c)
}

func (r *Consumer) startClosing(c *Conn) {
	// before the state change, so that ConnectToNSQD sees it if it hasn't
	// added c yet
	c.Close()
	r.updateState(func(s *consumerState) effects {
		if c.state == nil {
			return effects{}
		}
		return s.startedClosing(c.state)
	})
}

func (r *Consumer) onConnClose(c *Conn) {
	r.mtx.Lock()
	if r.connections[c.String()] == c {
		delete(r.connections, c.String())
	}
	left := len(r.connections)
	r.mtx.Unlock()

	r.log(LogLevelInfo, event("connections left alive", "connections", left), "there are %d connections left alive", left)

	// this might be the last one, which stops the consumer
	r.updateState(func(s *consumerState) effects {
		return s.closed(c.state)
	})

	if r.stopCtx.Err() != nil {
		return
	}

	r.mtx.Lock()
	numLookupd := len(r.lookupdHTTPAddrs)
	// only one loop per address
	reconnect := numLookupd == 0 && !r.reconnecting[c.String()] && indexOf(c.String(), r.nsqdTCPAddrs) >= 0
	if reconnect {
		r.reconnecting[c.String()] = true
	}
	r.mtx.Unlock()
	if numLookupd > 0 {
		// trigger a poll of the lookupd
		select {
		case r.lookupdRecheckChan <- 1:
		default:
		}
	} else if reconnect {
		// there are no lookupd and we still have this nsqd TCP address in our list...
		// try to reconnect after a bit
		go r.reconnectLoop(c.String())
	}
}

// reconnectLoop tries to connect to addr until it succeeds or addr is removed
func (r *Consumer) reconnectLoop(addr string) {
	for {
		r.log(LogLevelInfo, event("re-connecting to nsqd", "nsqd", addr, "delay", r.config.LookupdPollInterval), "(%s) re-connecting in %s", addr, r.config.LookupdPollInterval)
		select {
		case <-time.After(r.config.LookupdPollInterval):
		case <-r.stopCtx.Done():
			return
		}
		if r.reconnected(addr) {
			return
		}
		err := r.ConnectToNSQD(addr)
		if r.stopCtx.Err() != nil {
			return
		}
		if err != nil && err != ErrAlreadyConnected {
			r.log(LogLevelError, event("error connecting to nsqd", "nsqd", addr, "error", err), "(%s) error connecting to nsqd - %s", addr, err)
		}
		if r.reconnected(addr) {
			return
		}
	}
}

// reconnected returns whether reconnectLoop is done. We can't rely on the
// error from ConnectToNSQD, because the connection could have closed since
// then.
func (r *Consumer) reconnected(addr string) bool {
	r.mtx.Lock()
	_, connected := r.connections[addr]
	removed := indexOf(addr, r.nsqdTCPAddrs) == -1
	done := connected || removed
	if done {
		delete(r.reconnecting, addr)
	}
	r.mtx.Unlock()

	if removed {
		r.log(LogLevelWarning, event("skipped reconnect after removal", "nsqd", addr), "(%s) skipped reconnect after removal...", addr)
	}
	return done
}

// updateState is the only way to change the state. change is called with mtx
// held and must not block.
func (r *Consumer) updateState(change func(*consumerState) effects) {
	r.mtx.Lock()
	e := change(r.state)
	// NOTE: these don't block, and have to happen in the order of the events
	for _, c := range e.rdyChanged {
		c.conn.requestRDY(c.rdy)
	}
	if e.startTimer {
		time.AfterFunc(e.timerDelay, r.onBackoffTimeout)
	}
	maxInFlight := r.state.maxInFlight
	r.mtx.Unlock()

	if e.transition != nil {
		r.logTransition(e.transition, e.timerDelay, maxInFlight)
	}
	if e.closeHandlers {
		// no connections left, and there won't be another one
		r.log(LogLevelInfo, event("stopping handlers"), "stopping handlers")
		close(r.incomingMessages)
		if atomic.LoadInt32(&r.runningHandlers) == 0 {
			// normally the last handler does this
			go r.exit()
		}
	}

	for _, c := range e.startClose {
		err := c.conn.WriteCommandWithContext(context.Background(), StartClose())
		if err != nil {
			r.log(LogLevelError, event("error sending CLS", "nsqd", c.conn.String(), "error", err), "(%s) error sending CLS - %s", c.conn.String(), err)
		}
	}
}

func (r *Consumer) logTransition(t *transition, delay time.Duration, maxInFlight int64) {
	r.log(LogLevelDebug, event("state changed",
		"from", t.from.String(), "to", t.to.String(), "cause", t.event.String(), "backoff_level", t.level),
		"state %s -> %s (%s, backoff level %d)", t.from, t.to, t.event, t.level)

	switch t.to {
	case modeWaiting:
		r.log(LogLevelWarning, event("backing off, setting all to RDY 0",
			"delay", delay, "backoff_level", t.level),
			"backing off for %s (backoff level %d), setting all to RDY 0",
			delay, t.level)
	case modeTesting:
		r.log(LogLevelWarning, event("backoff timeout expired, testing with RDY 1"),
			"backoff timeout expired, testing with RDY 1")
	case modeFlowing:
		r.log(LogLevelWarning, event("exiting backoff", "max_in_flight", maxInFlight),
			"exiting backoff, max in flight %d", maxInFlight)
	}
}

func (r *Consumer) onBackoffTimeout() {
	r.updateState(func(s *consumerState) effects { return s.handle(timerFired) })
}

func (r *Consumer) rdyLoop() {
	redistributeTicker := time.NewTicker(r.config.RDYRedistributeInterval)

	for {
		select {
		case <-redistributeTicker.C:
			r.updateState(r.redistributeRDY)
		case <-r.exitChan:
			goto exit
		}
	}

exit:
	redistributeTicker.Stop()
	r.log(LogLevelInfo, event("rdyLoop exiting"), "rdyLoop exiting")
	r.wg.Done()
}

// redistributeRDY rotates RDY when there isn't enough for every connection
func (r *Consumer) redistributeRDY(s *consumerState) effects {
	return s.takeTurns(func(c *stateConn) bool {
		return time.Since(c.conn.LastMessageTime()) > r.config.LowRdyIdleTimeout ||
			time.Since(c.conn.LastRdyTime()) > r.config.LowRdyTimeout
	})
}

// Stop will initiate a graceful stop of the Consumer (permanent)
//
// Handlers have 30 seconds to finish in-flight messages. After 25 seconds, the
// ones that no handler has started on are requeued so that they don't have to
// time out.
//
// NOTE: receive on StopChan to block until this process completes
func (r *Consumer) Stop() {
	r.mtx.RLock()
	running := r.state.running()
	r.mtx.RUnlock()
	if !running {
		return
	}

	r.log(LogLevelInfo, event("stopping"), "stopping...")

	r.updateState(func(s *consumerState) effects {
		// cancel connection attempts
		r.cancelStop()
		e := s.handle(stopCalled)
		if !e.closeHandlers {
			// early enough to finish before we exit
			time.AfterFunc(r.returnTimeout, r.returnMessages)

			// if this takes too long handlers are blocked on processing
			// messages, so we can't just close their channel (if any adtl.
			// messages were pending processing we would cause a panic)
			//
			// instead, we just bypass that and skip to the final exit
			time.AfterFunc(r.stopTimeout, r.exit)
		}
		return e
	})
}

// AddHandler sets the Handler for messages received by this Consumer. This can be called
// multiple times to add additional handlers. Handler will have a 1:1 ratio to message handling goroutines.
//
// # This panics if called after connecting to NSQD or NSQ Lookupd
//
// (see Handler or HandlerFunc for details on implementing this interface)
func (r *Consumer) AddHandler(handler Handler) {
	r.AddConcurrentHandlers(handler, 1)
}

// AddConcurrentHandlers sets the Handler for messages received by this Consumer.  It
// takes a second argument which indicates the number of goroutines to spawn for
// message handling.
//
// # This panics if called after connecting to NSQD or NSQ Lookupd
//
// (see Handler or HandlerFunc for details on implementing this interface)
func (r *Consumer) AddConcurrentHandlers(handler Handler, concurrency int) {
	if atomic.LoadInt32(&r.connectedFlag) == 1 {
		panic("already connected")
	}

	atomic.AddInt32(&r.runningHandlers, int32(concurrency))
	for i := 0; i < concurrency; i++ {
		go r.handlerLoop(handler)
	}
}

func (r *Consumer) handlerLoop(handler Handler) {
	r.log(LogLevelDebug, event("starting handler"), "starting Handler")

	for {
		message, ok := <-r.incomingMessages
		if !ok {
			goto exit
		}

		if r.returnCtx.Err() != nil {
			message.RequeueWithoutBackoff(0)
			continue
		}

		if r.shouldFailMessage(message, handler) {
			message.Finish()
			continue
		}

		err := handler.HandleMessage(message)
		if err != nil {
			r.log(LogLevelError, event("handler returned error",
				"error", err, "msg_id", string(message.ID[:]),
				"attempts", message.Attempts), "Handler returned error (%s) for msg %s", err, message.ID)
			if !message.IsAutoResponseDisabled() {
				message.Requeue(-1)
			}
			continue
		}

		if !message.IsAutoResponseDisabled() {
			message.Finish()
		}
	}

exit:
	r.log(LogLevelDebug, event("stopping handler"), "stopping Handler")
	if atomic.AddInt32(&r.runningHandlers, -1) == 0 {
		r.exit()
	}
}

func (r *Consumer) shouldFailMessage(message *Message, handler interface{}) bool {
	// message passed the max number of attempts
	if r.config.MaxAttempts > 0 && message.Attempts > r.config.MaxAttempts {
		r.log(LogLevelWarning, event("message exceeded max attempts, giving up",
			"msg_id", string(message.ID[:]),
			"attempts", message.Attempts), "msg %s attempted %d times, giving up",
			message.ID, message.Attempts)

		logger, ok := handler.(FailedMessageLogger)
		if ok {
			logger.LogFailedMessage(message)
		}

		return true
	}
	return false
}

func (r *Consumer) exit() {
	r.exitHandler.Do(func() {
		close(r.exitChan)
		r.wg.Wait()
		close(r.StopChan)
	})
}

func (r *Consumer) logEnabled(lvl LogLevel) bool {
	logger, logLvl := r.getLogger(lvl)
	return logEnabled(logger, logLvl, lvl)
}

func (r *Consumer) log(lvl LogLevel, e logEvent, line string, args ...any) {
	logger, logLvl := r.getLogger(lvl)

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

	logger.Output(2, fmt.Sprintf("%-4s %3d [%s/%s] %s",
		lvl, r.id, r.topic, r.channel,
		fmt.Sprintf(line, args...)))
}

func buildLookupAddr(addr, topic string) (string, error) {
	urlString := addr
	if !strings.Contains(urlString, "://") {
		urlString = "http://" + addr
	}

	u, err := url.Parse(urlString)
	if err != nil {
		return "", err
	}

	if u.Port() == "" {
		return "", errors.New("missing port")
	}

	if u.Path == "/" || u.Path == "" {
		u.Path = "/lookup"
	}

	v, _ := url.ParseQuery(u.RawQuery)
	v.Add("topic", topic)
	u.RawQuery = v.Encode()
	return u.String(), nil
}

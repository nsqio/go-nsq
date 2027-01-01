package nsq

import (
	"math/rand"
	"slices"
	"time"
)

// consumerMode is the state of a Consumer, see docs/consumer-state-machine.md
type consumerMode int

const (
	// messages flow, up to max-in-flight
	modeFlowing consumerMode = iota
	// backing off, no messages until the timer fires
	modeWaiting
	// backing off, one message at a time to test the waters
	modeTesting
	// permanent, Stop was called
	modeStopping
)

func (m consumerMode) String() string {
	switch m {
	case modeFlowing:
		return "flowing"
	case modeWaiting:
		return "waiting"
	case modeTesting:
		return "testing"
	case modeStopping:
		return "stopping"
	}
	return "invalid"
}

// stateEvent is an event that can change the mode
type stateEvent int

const (
	messageSucceeded stateEvent = iota
	messageFailed
	messageRequeued // without backoff
	timerFired
	stopCalled
)

func (ev stateEvent) String() string {
	switch ev {
	case messageSucceeded:
		return "message succeeded"
	case messageFailed:
		return "message failed"
	case messageRequeued:
		return "message requeued without backoff"
	case timerFired:
		return "timer fired"
	case stopCalled:
		return "Stop"
	}
	return "invalid"
}

// transition is a change of mode
type transition struct {
	event    stateEvent
	from, to consumerMode
	level    int // after the transition
}

// stateConn is what consumerState knows about a connection
type stateConn struct {
	// the RDY count this connection should have
	rdy int64

	maxRdy  int64
	closing bool

	conn *Conn // for the Consumer, unused here
}

// canReceive returns whether c can have RDY
func (c *stateConn) canReceive() bool {
	return !c.closing && c.maxRdy > 0
}

// effects is what the Consumer has to do after an event
type effects struct {
	// nil if the mode didn't change
	transition *transition

	// open connections with a new rdy
	rdyChanged []*stateConn

	// handle timerFired after timerDelay
	startTimer bool
	timerDelay time.Duration

	// connections to send CLS to
	startClose []*stateConn

	// set once, when no connection can deliver messages anymore and it's safe
	// to close the channel to the handlers
	closeHandlers bool
}

// consumerState decides the RDY of every connection, backoff, and when a
// Consumer has stopped. It does no I/O, and starts no goroutines or timers.
//
// It's not safe for concurrent use. The caller has to hold a lock, also while
// it carries out the returned effects so that newer ones can't overtake them
// (startClose and closeHandlers can wait).
//
// NOTE: docs/consumer-model has a model of this, change them together
type consumerState struct {
	mode        consumerMode
	level       int // backoff level, 0 when not in backoff
	maxInFlight int64

	// open or closing, in the order they get RDY when there isn't enough for
	// every connection
	conns []*stateConn

	strategy   BackoffStrategy
	maxBackoff time.Duration
	rng        *rand.Rand
}

func newConsumerState(maxInFlight int64, strategy BackoffStrategy, maxBackoff time.Duration, rng *rand.Rand) *consumerState {
	return &consumerState{
		maxInFlight: maxInFlight,
		strategy:    strategy,
		maxBackoff:  maxBackoff,
		rng:         rng,
	}
}

func (s *consumerState) running() bool {
	return s.mode != modeStopping
}

// budget is the max total RDY
func (s *consumerState) budget() int64 {
	switch s.mode {
	case modeFlowing:
		return max(s.maxInFlight, 0)
	case modeTesting:
		return min(max(s.maxInFlight, 0), 1)
	}
	return 0
}

// opened adds a connection. It returns nil if the consumer is stopping, and
// the caller has to close the connection.
func (s *consumerState) opened(maxRdy int64) (*stateConn, effects) {
	if !s.running() {
		return nil, effects{}
	}
	c := &stateConn{maxRdy: maxRdy}
	// random, because consumers can discover the same nsqd in the same order
	// and shouldn't all prefer the first one
	s.conns = slices.Insert(s.conns, s.rng.Intn(len(s.conns)+1), c)
	return c, s.divide()
}

// startedClosing is called when a connection won't deliver new messages (it
// failed, is being disconnected, or nsqd acknowledged CLS). There can still be
// messages in flight.
func (s *consumerState) startedClosing(c *stateConn) effects {
	c.closing = true
	c.rdy = 0
	return s.divide()
}

// closed removes a connection, after its last in-flight message
func (s *consumerState) closed(c *stateConn) effects {
	i := slices.Index(s.conns, c)
	if i < 0 {
		return effects{}
	}
	s.conns = slices.Delete(s.conns, i, i+1)
	if !s.running() && len(s.conns) == 0 {
		return effects{closeHandlers: true}
	}
	return s.divide()
}

// next has all of the transitions, without side effects. Events that aren't
// listed for a mode are ignored.
func (s *consumerState) next(ev stateEvent) (consumerMode, int) {
	if ev == stopCalled {
		return modeStopping, 0
	}

	switch s.mode {
	case modeFlowing:
		if ev == messageFailed && s.canRaiseLevel() {
			return modeWaiting, s.level + 1
		}

	case modeWaiting:
		// ignore messages that were already in flight, otherwise many failures
		// at once immediately result in max backoff
		if ev == timerFired {
			return modeTesting, s.level
		}

	case modeTesting:
		switch ev {
		case messageSucceeded:
			if s.level == 1 {
				return modeFlowing, 0
			}
			return modeWaiting, s.level - 1
		case messageFailed:
			if s.canRaiseLevel() {
				return modeWaiting, s.level + 1
			}
			return modeWaiting, s.level
		case messageRequeued:
			return modeWaiting, s.level
		}

	case modeStopping:
		// permanent, the timer can still fire
	}
	return s.mode, s.level
}

func (s *consumerState) canRaiseLevel() bool {
	return s.strategy.Calculate(s.level+1) <= s.maxBackoff
}

// handle is the only place that changes mode and level.
//
// NOTE: this has to happen before sending the FIN or REQ of a message. The new
// RDY count has to go first, otherwise nsqd can send another message.
func (s *consumerState) handle(ev stateEvent) effects {
	mode, level := s.next(ev)
	if mode == s.mode {
		return effects{}
	}
	t := &transition{event: ev, from: s.mode, to: mode, level: level}
	s.mode, s.level = mode, level

	var e effects
	switch mode {
	case modeFlowing, modeTesting:
		e = s.divide()
	case modeWaiting:
		e = s.divide()
		e.startTimer = true
		e.timerDelay = min(s.strategy.Calculate(level), s.maxBackoff)
	case modeStopping:
		e = s.closeAll()
	}
	e.transition = t
	return e
}

func (s *consumerState) setMaxInFlight(n int64) effects {
	s.maxInFlight = n
	return s.divide()
}

// takeTurns moves RDY from connections that yield to ones without, when there
// isn't enough for every connection. Each one has to yield eventually,
// otherwise others starve.
func (s *consumerState) takeTurns(yields func(*stateConn) bool) effects {
	var holders, others []*stateConn
	for _, c := range s.conns {
		if c.rdy > 0 {
			holders = append(holders, c)
		} else if c.canReceive() {
			others = append(others, c)
		}
	}
	if len(others) == 0 {
		return effects{}
	}

	var e effects
	for _, c := range holders {
		if len(others) == 0 {
			break
		}
		if !yields(c) {
			continue
		}
		// each has 1, see divide
		c.rdy, others[0].rdy = 0, 1
		e.rdyChanged = append(e.rdyChanged, c, others[0])
		others = others[1:]
		s.moveToEnd(c)
	}
	return e
}

// closeAll asks to send CLS to every open connection
func (s *consumerState) closeAll() effects {
	if len(s.conns) == 0 {
		return effects{closeHandlers: true}
	}

	var e effects
	for _, c := range s.conns {
		// not in rdyChanged, CLS implies RDY 0
		c.rdy = 0
		if !c.closing {
			e.startClose = append(e.startClose, c)
		}
	}
	return e
}

// divide sets the RDY of every connection so that it adds up to the budget (or
// less, if nsqd doesn't accept more)
func (s *consumerState) divide() effects {
	if !s.running() {
		return effects{}
	}

	var receivers []*stateConn
	for _, c := range s.conns {
		if c.canReceive() {
			receivers = append(receivers, c)
		}
	}
	left := s.budget()

	if left < int64(len(receivers)) {
		// not enough for all, connections that already have RDY keep it
		slices.SortStableFunc(receivers, func(a, b *stateConn) int {
			return int(min(b.rdy, 1) - min(a.rdy, 1))
		})
	} else {
		// lowest max RDY first, so that others can get the rest
		slices.SortStableFunc(receivers, func(a, b *stateConn) int {
			switch {
			case a.maxRdy < b.maxRdy:
				return -1
			case a.maxRdy > b.maxRdy:
				return 1
			}
			return 0
		})
	}

	var e effects
	for i, c := range receivers {
		// an equal share of what's left, rounded up (1 for the first ones if
		// there isn't enough for all)
		n := int64(len(receivers) - i)
		rdy := min((left+n-1)/n, c.maxRdy)
		left -= rdy
		if rdy == c.rdy {
			continue
		}
		c.rdy = rdy
		e.rdyChanged = append(e.rdyChanged, c)
		if rdy == 0 {
			s.moveToEnd(c)
		}
	}
	return e
}

func (s *consumerState) moveToEnd(c *stateConn) {
	i := slices.Index(s.conns, c)
	s.conns = append(slices.Delete(s.conns, i, i+1), c)
}

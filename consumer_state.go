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
	// Stop was called, there still are connections
	modeStopping
	// permanent
	modeStopped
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
	case modeStopped:
		return "stopped"
	}
	return "invalid"
}

// answerKind is how a handler answered a message
type answerKind int

const (
	answerSuccess answerKind = iota
	answerFailure
	// requeued without backoff
	answerNeutral
)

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
// It's not safe for concurrent use. The caller has to hold a lock, also
// while it carries out the returned effects so that newer ones can't overtake
// them (startClose and closeHandlers can wait).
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
	return s.mode != modeStopping && s.mode != modeStopped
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
		s.mode = modeStopped
		return effects{closeHandlers: true}
	}
	return s.divide()
}

// answered has to be called before sending the FIN or REQ of a message. The
// new RDY count has to go first, otherwise nsqd can send another message.
func (s *consumerState) answered(kind answerKind) effects {
	switch s.mode {
	case modeFlowing:
		if kind == answerFailure && s.canRaiseLevel() {
			s.level++
			return s.wait()
		}
	case modeTesting:
		switch kind {
		case answerSuccess:
			s.level--
			if s.level == 0 {
				s.mode = modeFlowing
				return s.divide()
			}
		case answerFailure:
			if s.canRaiseLevel() {
				s.level++
			}
		}
		return s.wait()
	}
	// while waiting, ignore messages that were already in flight, otherwise
	// many failures at once immediately result in max backoff
	return effects{}
}

func (s *consumerState) canRaiseLevel() bool {
	return s.strategy.Calculate(s.level+1) <= s.maxBackoff
}

func (s *consumerState) wait() effects {
	s.mode = modeWaiting
	e := s.divide()
	e.startTimer = true
	e.timerDelay = min(s.strategy.Calculate(s.level), s.maxBackoff)
	return e
}

// timerFired is called when the backoff timer fires. There's never more than
// one, so we only have to ignore it after stop.
func (s *consumerState) timerFired() effects {
	if s.mode != modeWaiting {
		return effects{}
	}
	s.mode = modeTesting
	return s.divide()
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

// stop is permanent. When there are connections, the caller has to call gaveUp
// if they take too long to close.
func (s *consumerState) stop() effects {
	if !s.running() {
		return effects{}
	}
	s.level = 0
	if len(s.conns) == 0 {
		s.mode = modeStopped
		return effects{closeHandlers: true}
	}

	s.mode = modeStopping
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

// gaveUp is called when handlers take too long to answer after stop. They can
// still do that, so their channel is only closed after the last connection.
func (s *consumerState) gaveUp() {
	if s.mode == modeStopping {
		s.mode = modeStopped
	}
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

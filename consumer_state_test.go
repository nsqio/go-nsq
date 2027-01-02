package nsq

import (
	"fmt"
	"math/rand"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"
)

// levelStrategy waits 1ms per level, so that a delay identifies the level
type levelStrategy struct{}

func (levelStrategy) Calculate(attempt int) time.Duration {
	return time.Duration(attempt) * time.Millisecond
}

const testMaxLevel = 3

func newTestState(maxInFlight int64, seed int64) *consumerState {
	return newConsumerState(maxInFlight, levelStrategy{}, testMaxLevel*time.Millisecond,
		rand.New(rand.NewSource(seed)))
}

func openConns(s *consumerState, n int) []*stateConn {
	var conns []*stateConn
	for i := 0; i < n; i++ {
		c, _ := s.opened(2500)
		conns = append(conns, c)
	}
	return conns
}

// rdys returns the RDY counts of conns, largest first
func rdys(conns []*stateConn) []int64 {
	var counts []int64
	for _, c := range conns {
		counts = append(counts, c.rdy)
	}
	slices.Sort(counts)
	slices.Reverse(counts)
	return counts
}

// TestConsumerStateTransitions is the table in docs/consumer-state-machine.md
func TestConsumerStateTransitions(t *testing.T) {
	type state struct {
		mode  consumerMode
		level int
	}
	// anything that isn't here changes nothing
	changes := map[state]map[stateEvent]state{
		{modeFlowing, 0}: {
			messageFailed: {modeWaiting, 1},
			stopCalled:    {modeStopping, 0},
		},
		{modeWaiting, 2}: {
			timerFired: {modeTesting, 2},
			stopCalled: {modeStopping, 0},
		},
		{modeTesting, 1}: {
			messageSucceeded: {modeFlowing, 0},
			messageFailed:    {modeWaiting, 2},
			messageRequeued:  {modeWaiting, 1},
			stopCalled:       {modeStopping, 0},
		},
		{modeTesting, testMaxLevel}: {
			messageSucceeded: {modeWaiting, testMaxLevel - 1},
			messageFailed:    {modeWaiting, testMaxLevel},
			messageRequeued:  {modeWaiting, testMaxLevel},
			stopCalled:       {modeStopping, 0},
		},
		{modeStopping, 0}: {},
	}
	for from, expected := range changes {
		for ev := messageSucceeded; ev <= stopCalled; ev++ {
			t.Run(fmt.Sprintf("%s %d %s", from.mode, from.level, ev), func(t *testing.T) {
				s := newTestState(5, 1)
				openConns(s, 2)
				s.mode, s.level = from.mode, from.level
				s.divide()

				want, ok := expected[ev]
				if !ok {
					want = from
				}
				e := s.handle(ev)
				if got := (state{s.mode, s.level}); got != want {
					t.Fatalf("got %v, want %v", got, want)
				}
				if starts := ok && want.mode == modeWaiting; e.startTimer != starts {
					t.Fatalf("startTimer is %v, want %v", e.startTimer, starts)
				}
				if delay := time.Duration(want.level) * time.Millisecond; e.startTimer && e.timerDelay != delay {
					t.Fatalf("timerDelay is %s, want %s", e.timerDelay, delay)
				}
			})
		}
	}
}

// TestConsumerStateDiagram compares next with the diagram in
// docs/consumer-state-machine.md
func TestConsumerStateDiagram(t *testing.T) {
	type arrow struct {
		from, to string
	}
	doc, err := os.ReadFile("docs/consumer-state-machine.md")
	if err != nil {
		t.Fatal(err)
	}
	labels := make(map[arrow]string)
	for _, m := range regexp.MustCompile(`(?m)^ +(\w+) --> (\w+): (.+)$`).FindAllStringSubmatch(string(doc), -1) {
		labels[arrow{m[1], m[2]}] = m[3]
	}

	events := make(map[arrow]map[stateEvent]bool)
	for mode := modeFlowing; mode <= modeStopping; mode++ {
		for level := 0; level <= testMaxLevel; level++ {
			if backoff := mode == modeWaiting || mode == modeTesting; backoff != (level > 0) {
				continue
			}
			for ev := messageSucceeded; ev <= stopCalled; ev++ {
				s := newTestState(5, 1)
				s.mode, s.level = mode, level
				to, _ := s.next(ev)
				if to == mode {
					continue
				}
				a := arrow{mode.String(), to.String()}
				if events[a] == nil {
					events[a] = make(map[stateEvent]bool)
				}
				events[a][ev] = true
			}
		}
	}

	for a := range events {
		if _, ok := labels[a]; !ok {
			t.Errorf("%s --> %s is not in the diagram", a.from, a.to)
		}
	}
	for a, label := range labels {
		for ev := messageSucceeded; ev <= stopCalled; ev++ {
			// "message" is only there once per arrow
			name := strings.TrimPrefix(ev.String(), "message ")
			if inDiagram := strings.Contains(label, name); inDiagram != events[a][ev] {
				t.Errorf("%s --> %s for %q: %v in the diagram, %v in the code",
					a.from, a.to, ev, inDiagram, events[a][ev])
			}
		}
	}
}

func TestConsumerStateDivide(t *testing.T) {
	for _, tc := range []struct {
		maxInFlight int64
		maxRdys     []int64
		want        []int64
	}{
		{10, nil, nil},
		{0, []int64{2500, 2500}, []int64{0, 0}},
		{-1, []int64{2500, 2500}, []int64{0, 0}},
		{2, []int64{2500, 2500, 2500}, []int64{1, 1, 0}},
		{3, []int64{2500, 2500, 2500}, []int64{1, 1, 1}},
		{9, []int64{2500, 2500, 2500, 2500, 2500, 2500}, []int64{2, 2, 2, 1, 1, 1}},
		// others get what an nsqd doesn't accept
		{10, []int64{1, 2500, 2500}, []int64{5, 4, 1}},
		{10, []int64{1, 2, 3}, []int64{3, 2, 1}},
		{10, []int64{0, 2500}, []int64{10, 0}},
		{1, []int64{0, 2500}, []int64{1, 0}},
	} {
		t.Run(fmt.Sprintf("%d in %v", tc.maxInFlight, tc.maxRdys), func(t *testing.T) {
			s := newTestState(tc.maxInFlight, 1)
			var conns []*stateConn
			for _, maxRdy := range tc.maxRdys {
				c, _ := s.opened(maxRdy)
				conns = append(conns, c)
			}
			if got := rdys(conns); !slices.Equal(got, tc.want) {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
}

func TestConsumerStatePauseWhileTesting(t *testing.T) {
	s := newTestState(5, 1)
	conns := openConns(s, 2)
	s.handle(messageFailed)
	s.handle(timerFired)
	if got := rdys(conns); !slices.Equal(got, []int64{1, 0}) {
		t.Fatalf("got %v while testing", got)
	}
	s.setMaxInFlight(0)
	if got := rdys(conns); !slices.Equal(got, []int64{0, 0}) {
		t.Fatalf("got %v after pausing", got)
	}
	s.setMaxInFlight(5)
	if got := rdys(conns); !slices.Equal(got, []int64{1, 0}) {
		t.Fatalf("got %v after resuming", got)
	}
}

// less than 0 is the same as 0
func TestConsumerStateNegativeMaxInFlight(t *testing.T) {
	s := newTestState(5, 1)
	conns := openConns(s, 2)
	s.handle(messageFailed)
	s.handle(timerFired)
	s.setMaxInFlight(-1)
	if got := rdys(conns); got[0] != 0 || got[1] != 0 {
		t.Fatalf("got RDY %v", got)
	}
}

func TestConsumerStateStopTwice(t *testing.T) {
	s := newTestState(5, 1)
	conns := openConns(s, 1)
	if e := s.handle(stopCalled); len(e.startClose) != 1 {
		t.Fatal("did not start to close")
	}
	if e := s.handle(stopCalled); len(e.startClose) != 0 {
		t.Fatal("CLS was sent again")
	}
	if e := s.closed(conns[0]); !e.closeHandlers {
		t.Fatal("did not stop")
	}
	if e := s.handle(stopCalled); e.closeHandlers {
		t.Fatal("stopped twice") // that would panic
	}
}

func TestConsumerStateClosingGivesUpRDY(t *testing.T) {
	s := newTestState(10, 1)
	conns := openConns(s, 2)
	e := s.startedClosing(conns[0])
	if conns[0].rdy != 0 || conns[1].rdy != 10 {
		t.Fatalf("got RDY %d and %d, want 0 and 10", conns[0].rdy, conns[1].rdy)
	}
	if !slices.Equal(e.rdyChanged, conns[1:]) {
		t.Fatal("only the connection that stays open should get a new RDY")
	}
}

// a new connection waits for its turn
func TestConsumerStateOpenedKeepsRDY(t *testing.T) {
	for seed := int64(0); seed < 20; seed++ {
		s := newTestState(1, seed)
		first := openConns(s, 1)[0]
		openConns(s, 4)
		if first.rdy != 1 {
			t.Fatal("a new connection took the RDY of another one")
		}
	}
}

func TestConsumerStateClosedTwice(t *testing.T) {
	s := newTestState(5, 1)
	c := openConns(s, 1)[0]
	s.handle(stopCalled)
	s.startedClosing(c)
	if e := s.closed(c); !e.closeHandlers {
		t.Fatal("the handlers were not closed")
	}
	if e := s.closed(c); e.closeHandlers {
		t.Fatal("the handlers were closed twice")
	}
}

// after losing all connections, the first new one gets the test
func TestConsumerStateTestWaitsForConnection(t *testing.T) {
	s := newTestState(5, 1)
	c := openConns(s, 1)[0]
	s.handle(messageFailed)
	s.startedClosing(c)
	s.closed(c)
	s.handle(timerFired)
	if c, e := s.opened(2500); c.rdy != 1 || !slices.Equal(e.rdyChanged, []*stateConn{c}) {
		t.Fatalf("got RDY %d, want 1", c.rdy)
	}
}

func TestConsumerStateBackoffDisabled(t *testing.T) {
	s := newTestState(5, 1)
	s.maxBackoff = 0
	conns := openConns(s, 1)
	if e := s.handle(messageFailed); e.startTimer || s.mode != modeFlowing || conns[0].rdy != 5 {
		t.Fatalf("got mode %s, RDY %d", s.mode, conns[0].rdy)
	}
}

func TestConsumerStateTakesTurns(t *testing.T) {
	s := newTestState(2, 1)
	conns := openConns(s, 5)
	always := func(*stateConn) bool { return true }
	never := func(*stateConn) bool { return false }

	if e := s.takeTurns(never); len(e.rdyChanged) != 0 {
		t.Fatal("RDY was taken from a connection that does not yield")
	}
	got := make(map[*stateConn]int)
	for i := 0; i < 5; i++ {
		for _, c := range conns {
			got[c] += int(c.rdy)
		}
		s.takeTurns(always)
	}
	for _, c := range conns {
		if got[c] != 2 {
			t.Fatalf("a connection had RDY %d times in 5 turns, want 2", got[c])
		}
	}

	// also when every test fails
	s.handle(messageFailed)
	tested := make(map[*stateConn]bool)
	for range conns {
		s.handle(timerFired)
		for _, c := range conns {
			if c.rdy > 0 {
				tested[c] = true
			}
		}
		s.handle(messageFailed)
	}
	if len(tested) != len(conns) {
		t.Fatalf("%d of %d connections were tested", len(tested), len(conns))
	}
}

// consumers that discover nsqd in the same order shouldn't all use the first
// one
func TestConsumerStateSpreads(t *testing.T) {
	used := make(map[int]bool)
	for seed := int64(0); seed < 100; seed++ {
		s := newTestState(4, seed)
		conns := openConns(s, 4)
		s.handle(messageFailed)
		s.handle(timerFired)
		used[slices.IndexFunc(conns, func(c *stateConn) bool { return c.rdy > 0 })] = true
	}
	if len(used) != 4 {
		t.Fatalf("100 consumers only tested %d of 4 connections", len(used))
	}
}

// the max level must not depend on random delays (#195)
func TestConsumerStateFullJitterLevel(t *testing.T) {
	config := NewConfig()
	if err := config.Set("backoff_strategy", "full_jitter"); err != nil {
		t.Fatal(err)
	}
	s := newConsumerState(1, config.BackoffStrategy, config.MaxBackoffDuration, rand.New(rand.NewSource(1)))
	openConns(s, 1)
	for i := 0; i < 200; i++ {
		s.handle(messageFailed)
		s.handle(timerFired)
	}
	// 2^7 seconds is more than the default of 2 minutes
	if s.level != 6 {
		t.Fatalf("got level %d, want 6", s.level)
	}
}

// simConn is both ends of a connection
type simConn struct {
	c *stateConn

	busy      bool  // nsqd has messages
	want      int64 // RDY from effects, not sent yet
	sent      int64 // RDY that nsqd has
	inFlight  int   // messages that the handler has not answered
	answering bool  // answered, but FIN or REQ was not sent yet
	sentCls   bool
}

// stateSim simulates nsqd and handlers for a consumerState, its steps are the
// actions in docs/consumer-model/Consumer.tla
type stateSim struct {
	*consumerState
	t   *testing.T
	rng *rand.Rand
	log []string

	conns          []*simConn
	dialing        int
	timers         int
	failed         *simConn // its message led to the backoff
	handlersClosed bool
}

func (m *stateSim) fatalf(format string, args ...any) {
	m.t.Helper()
	last := m.log[max(0, len(m.log)-25):]
	m.t.Fatalf("%s, after:\n%s", fmt.Sprintf(format, args...), strings.Join(last, "\n"))
}

// apply carries out the effects and checks the rules
func (m *stateSim) apply(name string, before consumerMode, level int, e effects) {
	m.t.Helper()
	var counts []string
	for _, c := range m.conns {
		counts = append(counts, fmt.Sprintf("%d/%d/%d", c.c.rdy, c.sent, c.inFlight))
	}
	m.log = append(m.log, fmt.Sprintf("%-16s %s %d, max %d, rdy/sent/in flight: %s",
		name, m.mode, m.level, m.maxInFlight, strings.Join(counts, " ")))

	for _, c := range e.rdyChanged {
		i := slices.IndexFunc(m.conns, func(sc *simConn) bool { return sc.c == c })
		if i < 0 || c.closing {
			m.fatalf("new RDY for a connection that is not open")
		}
		m.conns[i].want = c.rdy
	}
	if e.startTimer {
		m.timers++
	}
	if e.closeHandlers {
		if m.handlersClosed {
			m.fatalf("closed the handlers twice")
		}
		m.handlersClosed = true
	}

	// WithinBudget, UsesBudget, OnlyOpen
	var budget, sum, accepted, receivers int64
	switch m.mode {
	case modeFlowing:
		budget = m.maxInFlight
	case modeTesting:
		budget = min(m.maxInFlight, 1)
	}
	for _, c := range m.conns {
		sum += c.c.rdy
		if c.c.closing {
			if c.c.rdy != 0 {
				m.fatalf("a closing connection has RDY %d", c.c.rdy)
			}
			continue
		}
		accepted += c.c.maxRdy
		if c.c.maxRdy > 0 {
			receivers++
		}
		if c.c.rdy < 0 || c.c.rdy > c.c.maxRdy {
			m.fatalf("RDY %d, but nsqd accepts %d", c.c.rdy, c.c.maxRdy)
		}
		if m.running() && c.want != c.c.rdy {
			m.fatalf("RDY changed to %d without an effect", c.c.rdy)
		}
	}
	if sum != min(budget, accepted) {
		m.fatalf("RDY adds up to %d, want %d", sum, min(budget, accepted))
	}
	for _, c := range m.conns {
		if !c.c.canReceive() {
			continue
		}
		if budget >= receivers && c.c.rdy == 0 {
			m.fatalf("a connection has RDY 0, although there is enough")
		}
		if budget < receivers && c.c.rdy > 1 {
			m.fatalf("a connection has RDY %d, others have none", c.c.rdy)
		}
	}
	if len(m.divide().rdyChanged) != 0 {
		m.fatalf("dividing again changes RDY")
	}

	// OneTimer
	if m.timers > 1 || (m.mode == modeWaiting && m.timers != 1) {
		m.fatalf("%d timers", m.timers)
	}
	// LevelFits
	if (m.level == 0) != (m.mode != modeWaiting && m.mode != modeTesting) || m.level > testMaxLevel {
		m.fatalf("level %d", m.level)
	}
	// OneStepPerWait
	if m.running() && m.level != level && (before == modeWaiting || m.mode == modeTesting) {
		m.fatalf("level changed from %d without a wait", level)
	}
	// StopIsFinal
	if before == modeStopping && m.mode != before {
		m.fatalf("was %s", before)
	}
	// NoneAfterFailure
	if m.mode != modeWaiting {
		m.failed = nil
	} else if m.failed != nil && !m.failed.answering && m.failed.sent != 0 {
		m.fatalf("nsqd can send another message right after a failure")
	}
	// NoPanic
	if m.handlersClosed && len(m.conns) != 0 {
		m.fatalf("handlers closed with %d connections", len(m.conns))
	}
}

// sendRDY sends the last RDY, nsqd ignores it after CLS
func (c *simConn) sendRDY() {
	if !c.sentCls && !c.c.closing {
		c.sent = c.want
	}
}

func (m *stateSim) open(maxRdy int64, busy bool) {
	mode, level := m.mode, m.level
	c, e := m.opened(maxRdy)
	if (c == nil) != (mode == modeStopping) {
		m.fatalf("opened returned %v while %s", c, mode)
	}
	if c != nil {
		m.conns = append(m.conns, &simConn{c: c, busy: busy})
	}
	m.apply("opened", mode, level, e)
}

func (m *stateSim) step(name string, event func() effects) {
	m.t.Helper()
	mode, level := m.mode, m.level
	m.apply(name, mode, level, event())
}

func (m *stateSim) startClosing(c *simConn) {
	m.step("closing", func() effects {
		c.sent = 0
		return m.startedClosing(c.c)
	})
}

func (m *stateSim) answer(c *simConn, ev stateEvent) {
	c.inFlight--
	c.answering = true
	m.step(ev.String(), func() effects {
		mode := m.mode
		e := m.handle(ev)
		if mode != modeWaiting && m.mode == modeWaiting {
			m.failed = c
		}
		return e
	})
}

// progress takes one of the steps that happen by themselves, if possible
func (m *stateSim) progress(c *simConn, step int, ev stateEvent) {
	nothing := func() effects { return effects{} }
	switch step {
	case 0: // nsqd sends a message
		if c.busy && int64(c.inFlight)+int64(btoi(c.answering)) < c.sent {
			if m.handlersClosed {
				m.fatalf("message after the handlers were closed")
			}
			c.inFlight++
			m.step("message", nothing)
		}
	case 1: // the handler answers
		if c.inFlight > 0 && !c.answering {
			m.answer(c, ev)
		}
	case 2: // writeLoop sends RDY, and then FIN or REQ
		if c.answering || c.sent != c.want {
			c.sendRDY()
			c.answering = false
			m.step("write", nothing)
		}
	case 3:
		if !m.running() && !c.sentCls && !c.c.closing {
			c.sentCls = true
			c.sent = 0
			m.step("CLS", nothing)
		}
	case 4:
		if c.sentCls && !c.c.closing {
			m.startClosing(c)
		}
	case 5:
		if c.c.closing && c.inFlight == 0 && !c.answering {
			m.conns = slices.DeleteFunc(m.conns, func(sc *simConn) bool { return sc == c })
			m.step("closed", func() effects { return m.closed(c.c) })
		}
	}
}

const progressSteps = 6

func btoi(b bool) int {
	if b {
		return 1
	}
	return 0
}

func (m *stateSim) fireTimer() {
	if m.timers > 0 {
		m.timers--
		m.step("timer", func() effects { return m.handle(timerFired) })
	}
}

func (m *stateSim) random() {
	var c *simConn
	if len(m.conns) > 0 {
		c = m.conns[m.rng.Intn(len(m.conns))]
	}
	switch n := m.rng.Intn(100); {
	case n < 70:
		if c != nil {
			ev := messageSucceeded
			if m.rng.Intn(4) == 0 {
				ev = stateEvent(m.rng.Intn(3))
			}
			m.progress(c, m.rng.Intn(progressSteps), ev)
		}
	case n < 80:
		m.fireTimer()
	case n < 86:
		m.step("turns", func() effects {
			return m.takeTurns(func(*stateConn) bool { return m.rng.Intn(2) == 0 })
		})
	case n < 90:
		if len(m.conns)+m.dialing < 5 && m.running() {
			m.dialing++
		}
	case n < 94:
		if m.dialing > 0 {
			m.dialing--
			m.open([]int64{0, 1, 2, 2500, 2500, 2500}[m.rng.Intn(6)], m.rng.Intn(4) > 0)
		}
	case n < 96:
		if c != nil && !c.c.closing {
			m.startClosing(c)
		}
	case n < 99:
		m.step("max in flight", func() effects { return m.setMaxInFlight(int64(m.rng.Intn(8))) })
	default:
		if m.rng.Intn(4) == 0 {
			if m.running() {
				m.step("stop", func() effects {
					var open []*stateConn
					for _, c := range m.consumerState.conns {
						if !c.closing {
							open = append(open, c)
						}
					}
					e := m.handle(stopCalled)
					if !slices.Equal(e.startClose, open) {
						m.fatalf("CLS for %d of %d connections", len(e.startClose), len(open))
					}
					return e
				})
			}
		}
	}
}

// settle runs everything that can happen until done, all messages succeed
func (m *stateSim) settle(what string, done func() bool) {
	m.t.Helper()
	for i := 0; i < 200; i++ {
		if done() {
			return
		}
		m.fireTimer()
		m.step("turns", func() effects {
			return m.takeTurns(func(*stateConn) bool { return true })
		})
		for _, c := range slices.Clone(m.conns) {
			for step := 0; step < progressSteps; step++ {
				m.progress(c, step, messageSucceeded)
			}
		}
	}
	m.fatalf("never %s", what)
}

// TestConsumerStateRandom checks the rules in docs/consumer-model on random
// events, first that nothing bad happens and then that the right things do
func TestConsumerStateRandom(t *testing.T) {
	reached := make(map[string]int)
	for seed := int64(0); seed < 3000; seed++ {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			rng := rand.New(rand.NewSource(seed))
			m := &stateSim{consumerState: newTestState(int64(rng.Intn(8)), seed), t: t, rng: rng}
			for i := 0; i < 300; i++ {
				mode := m.mode
				m.random()
				if mode != m.mode {
					reached[mode.String()+" to "+m.mode.String()]++
				}
			}

			if m.running() {
				// Recovers: with a single nsqd that has messages
				for _, c := range m.conns {
					c.busy = false
				}
				m.open(2500, true)
				if m.maxInFlight == 0 {
					m.step("resume", func() effects { return m.setMaxInFlight(1) })
				}
				m.settle("flowing", func() bool { return m.mode == modeFlowing })

				// NoStarving
				starved := make(map[*simConn]bool)
				for _, c := range m.conns {
					starved[c] = true
				}
				m.settle("RDY for all connections", func() bool {
					for c := range starved {
						if c.sent > 0 || !c.c.canReceive() {
							delete(starved, c)
						}
					}
					return len(starved) == 0
				})

				// Pauses
				m.step("pause", func() effects { return m.setMaxInFlight(0) })
				m.settle("paused", func() bool {
					return !slices.ContainsFunc(m.conns, func(c *simConn) bool {
						return c.sent > 0 || c.inFlight > 0
					})
				})
				m.step("stop", func() effects { return m.handle(stopCalled) })
			}

			// Stops
			m.settle("stopped", func() bool { return m.handlersClosed })
			for m.dialing > 0 {
				m.dialing--
				m.open(2500, true)
			}
		})
	}

	// make sure the random events actually get everywhere
	for _, change := range []string{
		"flowing to waiting", "waiting to testing", "testing to waiting", "testing to flowing",
		"flowing to stopping", "waiting to stopping", "testing to stopping",
	} {
		if reached[change] < 20 {
			t.Errorf("%s happened only %d times", change, reached[change])
		}
	}
}

# Consumer state machine

Status: built. The state machine is in [consumer_state.go](../consumer_state.go), and `Consumer`
uses it. The [model](consumer-model/Consumer.tla) of it was checked with TLC, see
[What was checked](#what-was-checked).

This is a parallel effort to three open pull requests, and contains what they do:

- [#389](https://github.com/nsqio/go-nsq/pull/389) (`context.Context`): its commits are in this
  branch. `Stop` uses it to give up connection attempts.
- [#326](https://github.com/nsqio/go-nsq/pull/326) (panic after `Stop`): the state machine refuses
  connections after `Stop`, and the loops that connect again end at once.
- [#390](https://github.com/nsqio/go-nsq/pull/390) (remainder of max-in-flight): see
  [Dividing RDY](#dividing-rdy).

## Goal

One place decides the RDY of all connections, backoff, and when the consumer has stopped.
Before, the application, each connection's `writeLoop`, `rdyLoop`, and three kinds of timers
all decided parts of that, each from what it saw at that moment.

It does not change the exported API, how connections are found, or how a message is handled.

## States

A consumer is in exactly one of these:

```mermaid
stateDiagram-v2
    [*] --> flowing
    flowing --> waiting: message failed (level = 1)
    waiting --> testing: timer
    testing --> flowing: message succeeded, level was 1
    testing --> waiting: message succeeded (level - 1), or failed (level + 1)
    flowing --> stopping: Stop
    waiting --> stopping: Stop
    testing --> stopping: Stop
    stopping --> stopped: last connection closed, or 30 s
    stopped --> [*]
```

| State | RDY of all connections together (the budget) | Leaves it when |
|---|---|---|
| `flowing` | max-in-flight | a message fails, or `Stop` |
| `waiting` | 0 | the backoff timer fires, or `Stop` |
| `testing` | 1, or 0 if max-in-flight is 0 | a message is answered, or `Stop` |
| `stopping` | 0 | all connections are closed, or 30 seconds passed |
| `stopped` | 0 | never |

Compared with the diagram in the `state-machine` branch:

- `active` is `flowing`, `drain` is `stopping`.
- `backoff` is two states. That is the "test water" state from the TODO.
- `idle` is gone. It is `flowing` without connections, and nothing behaves differently.
- `redistribute` is gone. It is something that happens in `flowing` and `testing`, and does
  not change what is allowed next.

`Stop` leaves backoff for good. After `CLS`, nsqd sets RDY to 0 and ignores any other RDY, so
there is nothing left to back off from.

## Events

Besides the state there are the backoff level, max-in-flight, and the connections, which are
`dialing`, `open` or `closing`. "Divide" means: calculate the RDY of all connections again,
see [below](#dividing-rdy).

| Event | `flowing` | `waiting` | `testing` | `stopping`, `stopped` |
|---|---|---|---|---|
| message succeeded | - | - | level - 1. If 0: `flowing`, else `waiting` | - |
| message failed | level = 1, `waiting` | - | level + 1, `waiting` | - |
| requeued without backoff | - | - | same level, `waiting` | - |
| backoff timer | cannot happen | `testing` | cannot happen | ignore |
| max-in-flight changed | divide | only remember it | divide | - |
| connection opened | divide | - | divide | **close it** |
| connection starts to close | divide among the others | - | divide among the others | - |
| connection closed | - | - | - | if it was the last one: close the channel to the handlers, `stopped` |
| time to take turns | move RDY to a connection without | - | the same | - |
| `Stop` | `stopping`, or `stopped` if there are no connections | the same | the same | - |
| 30 seconds after `Stop` | | | | `stopped`, but leave the channel open |

Each change of state also divides, with the new budget. Entering `waiting` starts the timer.

As today, the level only rises if the next delay is not above `max_backoff_duration`. A
failure in `flowing` for which that is not so changes nothing, so 0 turns backoff off.

## Dividing RDY

This is one function of the state, max-in-flight and the open connections. It has to follow
these rules, how it does that is up to it:

1. Only open connections get RDY. One that is closing gets none, also if a handler still has
   messages of it.
2. The sum is the budget. It is less only if all connections are at the largest RDY that their
   nsqd accepts.
3. If the budget is enough for all connections, each gets at least 1.
4. If not, none gets more than 1, and they take turns. The one that loses it goes to the end of
   the line. A new connection gets a random place in it, but takes RDY from nobody. Consumers can
   find the same nsqd in the same order, and should not all prefer the first ones.

[#390](https://github.com/nsqio/go-nsq/pull/390) (the remainder) follows from rule 2.
[#277](https://github.com/nsqio/go-nsq/pull/277) (more for busy connections) fits in rule 3.
Neither needs a change of the state machine.

Because the sum is never above the budget, nothing has to be tried again later. The 5 second
retry in `updateRDY` and the 1 second one in `resume` are not needed. If there is no connection
to test with, the next one that opens gets the test.

## How it fits in the code

- The state machine is a plain struct with one method per event. It has no goroutine, no
  channel, no clock and no I/O. It returns what to do: the RDY of each connection, start a
  timer, send `CLS`, close the channel to the handlers.
- `Consumer.updateState` is the only way to change it. It holds one lock while it calls the state
  machine and hands out the result, so that an older result cannot overtake a newer one. Nothing
  is written to the network with that lock. A custom `BackoffStrategy` is called with it, so it
  must not call the `Consumer`.
- Each connection has a place for the RDY that it should have. A newer one replaces it. Its
  `writeLoop` sends it. So an nsqd that is slow does not hold up the others, and `Conn.RDY` can
  be the old one for a moment after `ChangeMaxInFlight`.
- When a message is answered, `writeLoop` first calls the state machine, then sends the RDY of
  its own connection, and then `FIN` or `REQ`. If it sent `FIN` first, nsqd could send another
  message before it sees RDY 0.

A lock instead of an event loop, as in the branch: there each `FIN` waits for the loop, over
two channels, and the loop must never wait for a connection.

## What behaves differently

| | Before | Now |
|---|---|---|
| `Stop` while connecting | panics: send on closed channel | the attempt is given up |
| `ChangeMaxInFlight(0)` during `testing` | that connection keeps RDY 1 | RDY 0 |
| a connection closes, but a handler has a message of it | its RDY is lost until the handler is done | the others get it at once |
| `ChangeMaxInFlight` while backoff starts | rarely, a connection keeps its RDY during backoff | cannot happen |
| max-in-flight 9, 6 connections | 6 in flight | 9 |
| a connection fails right after `SUB` | it can stay in the list, and is never connected again | `ConnectToNSQD` returns `ErrClosing` |

The first four were reproduced with master at `b4b5ef0`, the fifth is
[#378](https://github.com/nsqio/go-nsq/issues/378), and the last one is from reading the code.
All but the fourth and the last one have a test in `consumer_rdy_test.go`.

## Decided

Both of these stay as they are today:

1. **Old messages count as a test.** In `testing`, any answer counts, also for a message that was
   sent before the failure. So backoff can end before the test message was even sent. The model
   shows how in 10 steps (`reach-OldEndsIt`). That answer came after the wait, so it says as much
   about now as the test.
2. **The test can move while its message is being handled.** Connections take turns in `testing`
   as in `flowing`: one gives up its RDY if its last message is older than `low_rdy_idle_timeout`,
   or its RDY older than `low_rdy_timeout`, also if a handler still works on that message. So a
   handler that is slow, or never answers, does not hold up the test. But then there can be more
   than one test message at a time. The first answer decides, and ones during `waiting` are ignored.

## Left out

`FullJitterStrategy` ([#195](https://github.com/nsqio/go-nsq/issues/195)) can raise the level too
far. That is a mistake of the strategy interface, not of the state machine.

Backoff after `E_FIN_FAILED` ([#116](https://github.com/nsqio/go-nsq/issues/116)) would be one
more event, that does the same as a failed message.

## What was checked

TLC tried every order in which things can happen, with 2 connections, max-in-flight and backoff
level up to 3, and with 3 connections and both up to 2. Things that must happen at some time
were checked with smaller sizes, and at most 4 to 6 failures and changes.

| Rule | |
|---|---|
| `WithinBudget`, `UsesBudget` | the RDY that was decided is exactly the budget |
| `WaitingIsQuiet` | in `waiting` all have RDY 0 |
| `NoneAfterFailure` | after a failure, that connection gets no message before the test |
| `NoPanic` | nothing is sent to the handlers after their channel was closed |
| `OneTimer` | there is never more than one backoff timer, so old ones need no check |
| `StopIsFinal`, `Stops` | `Stop` cannot be undone, and ends if the handlers answer |
| `OneStepPerWait` | the level never changes twice without a wait |
| `Recovers` | when failures end, it gets back to `flowing`, also if only one nsqd has messages |
| `NoStarving` | each open connection gets RDY again and again |
| `Pauses` | with max-in-flight 0, everything becomes quiet |

To show that these rules notice something, 10 checks put a mistake in, among them each one that
master has. All 10 are found. 6 more show that the model gets to the situations that matter.

```
TLA_JAR=~/tla2tools.jar docs/consumer-model/check.sh
```

### What that does not show

- It is not a proof. A problem that needs more connections or steps is not found.
- It checks this design, not Go code. `TestConsumerStateRandom` checks the same rules on random
  events with the Go code.
- The largest RDY of an nsqd, how long delays are, and nsqlookupd are not in the model.
- **More than max-in-flight can still be in flight** for a moment (`reach-OverMIF`). nsqd does
  not confirm RDY, so when RDY moves from one nsqd to another, both can send. That is so today
  too, and cannot be fixed in the client alone.

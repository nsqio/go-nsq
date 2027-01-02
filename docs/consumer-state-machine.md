# Consumer state machine

[consumer_state.go](../consumer_state.go) decides the RDY of every connection, backoff, and when a
consumer has stopped. These are its rules.

## States

```mermaid
stateDiagram-v2
    [*] --> flowing
    flowing --> waiting: message failed (level = 1)
    waiting --> testing: timer fired
    testing --> flowing: message succeeded, level was 1
    testing --> waiting: message succeeded (level - 1), failed (level + 1), or requeued without backoff
    flowing --> stopping: Stop
    waiting --> stopping: Stop
    testing --> stopping: Stop
```

| State | RDY of all connections together (the budget) |
|---|---|
| `flowing` | max-in-flight |
| `waiting` | 0 |
| `testing` | 1, or 0 if max-in-flight is 0 |
| `stopping` | 0, and it never leaves this state |

`next()` has all of these transitions (`TestConsumerStateDiagram` compares it with the diagram), and
`handle()` has what happens when we enter a state. Each transition is logged with its cause at the
debug level.

## Events

"Divide" means recalculating the RDY of every connection, which also happens on each transition.

| Event | `flowing` | `waiting` | `testing` | `stopping` |
|---|---|---|---|---|
| message succeeded | - | - | level - 1. If 0: `flowing`, else `waiting` | - |
| message failed | level = 1, `waiting` | - | level + 1, `waiting` | - |
| requeued without backoff | - | - | same level, `waiting` | - |
| backoff timer | cannot happen | `testing` | cannot happen | - |
| max-in-flight changed | divide | only remember it | divide | - |
| connection opened | divide | - | divide | refuse it |
| connection starts to close | divide among the others | - | divide among the others | - |
| connection closed | - | - | - | if it was the last one: close the channel to the handlers |
| time to take turns | move RDY to a connection without | - | the same | - |
| `Stop` | `stopping` | `stopping` | `stopping` | - |

Entering `waiting` starts the timer. The level only goes up if the next delay doesn't exceed
`max_backoff_duration`. If the very first one does, a failure in `flowing` changes nothing, which is how
0 disables backoff.

## Dividing RDY

1. Only open connections get RDY, closing ones don't.
2. It adds up to the budget, or less if every connection is already at the max RDY of its `nsqd`.
3. If there's enough for every connection, each gets at least 1.
4. If not, none gets more than 1 and they take turns. A new connection gets a random place in line,
   because consumers can discover the same `nsqd` in the same order.

## Locks and order

- `Consumer.updateState` is the only way to change the state. It hands out new RDY counts
  with the lock still held, so an older decision can't overtake a newer one. We never write to the
  network with that lock.
- Each connection's `writeLoop` sends its own RDY, so a slow `nsqd` doesn't hold up the others.
- It sends RDY before the `FIN` or `REQ` that caused it, otherwise `nsqd` could send another message
  before it sees RDY 0. Commands that are flushed together stay in that order.

## Decisions

The last three can exceed max-in-flight. `nsqd` also doesn't acknowledge RDY, so when we move it to
another connection both can send for a moment.

- Old messages count as a test. In `testing` any response counts, even for a message that was sent
  before the failure.
- Connections take turns while a message is being handled. One gives up its RDY if its last message
  is older than `low_rdy_idle_timeout`, or its RDY is older than `low_rdy_timeout`, so a stuck handler
  doesn't hold up the other connections.
- The test can move to another connection while its message is being handled, so a slow handler
  doesn't hold it up. There can be more than one test message then, and the first response decides.
- A closing connection gives up its RDY right away, even if handlers still have messages from it. We
  can handle more than max-in-flight until they're done. `nsqd` redelivers those messages anyway, and a
  stuck handler would hold up the others.

## Stopping

`Stop` sends `CLS`, and handlers continue with the messages in flight. The consumer has stopped when all
connections are closed.

- After 25 seconds, we requeue messages that no handler has started on. That's early enough for
  connections to still close as usual.
- After 30 seconds, the consumer exits even if handlers aren't done, and `nsqd` redelivers their
  messages when they time out. We don't requeue those, a handler can still be working on them.

These timeouts aren't part of the state machine, a requeued message is just another response.

## The model

[Consumer.tla](consumer-model/Consumer.tla) has the same rules, for TLC to try every order of events
with 2 or 3 connections. CI doesn't run it, so run it when a rule changes:

```
TLA_JAR=~/tla2tools.jar docs/consumer-model/check.sh
```

`TestConsumerStateRandom` checks the same rules against the Go code, but only in random orders.

It doesn't model the max RDY of an `nsqd`, the length of delays, connections that fail before the
consumer uses them, reconnecting, or `nsqlookupd`. It also assumes that `nsqd` sends nothing more to a
closing connection, but `DisconnectFromNSQD` doesn't tell `nsqd` when handlers still have messages.

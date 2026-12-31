------------------------------- MODULE Consumer -------------------------------
(* When a consumer sends RDY, how it backs off, and how it stops. One consumer, a few
   connections to nsqd. Leaves out what is in a message, nsqlookupd, the length of
   delays, and the largest RDY that an nsqd accepts.

   Each action of the consumer is one step under one lock: it takes an event, and decides
   the RDY of all connections. Each connection writes that later, by itself, so nsqd can
   have an old RDY. A connection writes its RDY before the FIN or REQ that led to it.

   How RDY is divided is left open: Alloc has every result that is allowed, and TLC tries
   all of them. So a better division does not need a new model, if it follows Alloc. *)
EXTENDS Naturals, FiniteSets, TLC
CONSTANTS Conn, Busy,  \* connections, and those whose nsqd has messages
          MaxMIF,      \* largest max-in-flight
          MaxLevel,    \* highest backoff level
          Limit,       \* how many things can go wrong or be changed, 0 is no limit
          Variants     \* mistakes that are put back
VARIABLES mode,    \* flowing, waiting, testing, stopping, stopped
          level,   \* backoff level
          mif,     \* max-in-flight
          conn,    \* none, dialing, open, closing
          want,    \* RDY that the consumer decided
          srv,     \* RDY that nsqd has
          work,    \* messages that nsqd sent, and the handler has not answered
          ans,     \* an answer was decided, but FIN or REQ is not written yet
          cls,     \* CLS was written
          timers,  \* backoff timers that run
          closed,  \* the channel to the handlers was closed
          cause,   \* connection whose message led to the backoff
          late,    \* only for a bug: RDY was calculated, but not set yet
          left,
          tested   \* only to look at: a message was sent since the test began
step == <<mode, level, mif, conn, want, srv, work, ans, cls, timers, closed, cause, late, left>>
vars == <<step, tested>>
Variant(x) == x \in Variants
NoConn == "nobody"
Zero == [c \in Conn |-> 0]
RECURSIVE Sum(_, _)
Sum(f, S) == IF S = {} THEN 0 ELSE LET c == CHOOSE c \in S : TRUE IN f[c] + Sum(f, S \ {c})
Total(f) == Sum(f, Conn)
Min(a, b) == IF a < b THEN a ELSE b
Open(cn) == {c \in Conn : cn[c] = "open"}
Live(cn) == {c \in Conn : cn[c] \in {"open", "closing"}}
Running == mode \in {"flowing", "waiting", "testing"}

(* What can be in flight *)
Budget(m, n) == CASE m = "flowing" -> n [] m = "testing" -> Min(1, n) [] OTHER -> 0
Alloc(m, n, cn) == LET b == Budget(m, n)  o == Open(cn) IN
  IF o = {} \/ b = 0 THEN {Zero}
  ELSE {f \in [Conn -> 0..b] :
          /\ \A c \in Conn \ o : f[c] = 0
          /\ Total(f) = IF Variant("dropsRemainder") /\ b > Cardinality(o)
                        THEN (b \div Cardinality(o)) * Cardinality(o) ELSE b
          /\ IF b >= Cardinality(o) THEN \A c \in o : f[c] >= 1 ELSE \A c \in o : f[c] <= 1}

Init == /\ mode = "flowing" /\ level = 0 /\ mif \in 1..MaxMIF
        /\ conn = [c \in Conn |-> "none"] /\ want = Zero /\ srv = Zero /\ work = Zero
        /\ ans = [c \in Conn |-> FALSE] /\ cls = [c \in Conn |-> FALSE]
        /\ timers = 0 /\ closed = FALSE /\ cause = NoConn /\ late = FALSE /\ left = Limit
        /\ tested = FALSE
Spend == IF Limit = 0 THEN left' = left ELSE left > 0 /\ left' = left - 1

(* Connections *)
Dial(c) == /\ Running /\ conn[c] = "none" /\ Spend /\ conn' = [conn EXCEPT ![c] = "dialing"]
           /\ UNCHANGED <<mode, level, mif, want, srv, work, ans, cls, timers, closed, cause, late>>
Dialed(c) == /\ conn[c] = "dialing"
             /\ IF Running \/ Variant("acceptsLate")
                THEN /\ conn' = [conn EXCEPT ![c] = "open"]
                     /\ IF Running THEN want' \in Alloc(mode, mif, conn')
                                   ELSE want' = [want EXCEPT ![c] = 1]
                ELSE conn' = [conn EXCEPT ![c] = "none"] /\ want' = want
             /\ srv' = [srv EXCEPT ![c] = 0] /\ cls' = [cls EXCEPT ![c] = FALSE]
             /\ UNCHANGED <<mode, level, mif, work, ans, timers, closed, cause, late, left>>
DialFails(c) == /\ conn[c] = "dialing" /\ conn' = [conn EXCEPT ![c] = "none"]
                /\ UNCHANGED <<mode, level, mif, want, srv, work, ans, cls, timers, closed, cause, late, left>>
StartClosing(c) == /\ conn' = [conn EXCEPT ![c] = "closing"] /\ srv' = [srv EXCEPT ![c] = 0]
                   /\ IF Variant("closingKeepsRdy") THEN want' = want
                      ELSE IF Running THEN want' \in Alloc(mode, mif, conn') ELSE want' = Zero
                   /\ UNCHANGED <<mode, level, mif, work, ans, cls, timers, closed, cause, late>>
\* the connection breaks, or the application disconnects
Breaks(c) == conn[c] = "open" /\ Spend /\ StartClosing(c)
\* nsqd confirms CLS. It has sent all messages before that
CloseWait(c) == conn[c] = "open" /\ cls[c] /\ StartClosing(c) /\ left' = left
Closed(c) == /\ conn[c] = "closing" /\ work[c] = 0 /\ ~ans[c]
             /\ conn' = [conn EXCEPT ![c] = "none"]
             /\ LET last == ~Running /\ Live(conn') = {} IN
                /\ closed' = (closed \/ last)
                /\ mode' = IF last THEN "stopped" ELSE mode
             /\ want' = IF ~Running THEN want
                        ELSE IF Variant("closingKeepsRdy") THEN CHOOSE f \in Alloc(mode, mif, conn') : TRUE
                        ELSE want
             /\ UNCHANGED <<level, mif, srv, work, ans, cls, timers, cause, late, left>>

(* Messages *)
Send(c) == /\ c \in Busy /\ conn[c] = "open" /\ work[c] + (IF ans[c] THEN 1 ELSE 0) < srv[c]
           /\ work' = [work EXCEPT ![c] = @ + 1]
           /\ UNCHANGED <<mode, level, mif, conn, want, srv, ans, cls, timers, closed, cause, late, left>>
\* start a wait at level l, or leave backoff
Enter(l, c) == /\ level' = l
               /\ mode' = IF l = 0 THEN "flowing" ELSE "waiting"
               /\ timers' = IF l = 0 THEN timers ELSE timers + 1
               /\ cause' = IF l = 0 THEN NoConn ELSE c
               /\ want' \in Alloc(mode', mif, conn)
Same == UNCHANGED <<mode, level, timers, cause, want>>
\* the handler answers. good: FIN, bad: REQ, neutral: REQ without backoff
Answer(c, kind) ==
  /\ conn[c] \in {"open", "closing"} /\ work[c] > 0 /\ ~ans[c]
  /\ work' = [work EXCEPT ![c] = @ - 1] /\ ans' = [ans EXCEPT ![c] = TRUE]
  /\ IF kind = "good" THEN left' = left ELSE Spend
  /\ CASE mode = "flowing" /\ kind = "bad" -> Enter(1, c)
       [] mode = "testing" /\ kind = "good" -> Enter(level - 1, c)
       [] mode = "testing" /\ kind = "bad" -> Enter(Min(level + 1, MaxLevel), c)
       [] mode = "testing" /\ kind = "neutral" -> Enter(level, c)
       [] OTHER -> Same
  /\ UNCHANGED <<mif, conn, srv, cls, closed, late>>
\* RDY only counts until CLS
Rdy(c) == IF cls[c] \/ conn[c] # "open" THEN srv[c] ELSE want[c]
WriteAnswer(c) == /\ ans[c] /\ ans' = [ans EXCEPT ![c] = FALSE]
                  /\ srv' = IF Variant("answerBeforeRdy") THEN srv ELSE [srv EXCEPT ![c] = Rdy(c)]
                  /\ UNCHANGED <<mode, level, mif, conn, want, work, cls, timers, closed, cause, late, left>>
WriteRdy(c) == /\ ~ans[c] /\ srv[c] # Rdy(c) /\ srv' = [srv EXCEPT ![c] = Rdy(c)]
               /\ UNCHANGED <<mode, level, mif, conn, want, work, ans, cls, timers, closed, cause, late, left>>

(* Backoff, and changes of max-in-flight *)
Timer == /\ timers > 0 /\ timers' = timers - 1
         /\ IF mode = "waiting" \/ Variant("timerAlwaysTests")
            THEN mode' = "testing" /\ want' \in Alloc("testing", mif, conn)
            ELSE UNCHANGED <<mode, want>>
         /\ UNCHANGED <<level, mif, conn, srv, work, ans, cls, closed, cause, late, left>>
SetMIF(n) == /\ Running /\ n # mif /\ Spend /\ mif' = n
             /\ IF Variant("calculatesEarly") /\ mode = "flowing" THEN late' = TRUE /\ want' = want
                ELSE IF Variant("backoffIgnoresPause") /\ mode = "testing" THEN UNCHANGED <<want, late>>
                ELSE want' \in Alloc(mode, n, conn) /\ late' = late
             /\ UNCHANGED <<mode, level, conn, srv, work, ans, cls, timers, closed, cause>>
SetLate == /\ late /\ late' = FALSE /\ Running /\ want' \in Alloc("flowing", mif, conn)
           /\ UNCHANGED <<mode, level, mif, conn, srv, work, ans, cls, timers, closed, cause, left>>
\* there are more connections than can have RDY, so they take turns
Turn(c) == /\ Running /\ conn[c] = "open" /\ want[c] = 0
           /\ ~Variant("noTurns") /\ ~(Variant("testStays") /\ mode = "testing")
           /\ \E h \in Conn :
                /\ want[h] > 0
                /\ want' = [want EXCEPT ![h] = @ - 1, ![c] = 1]
           /\ UNCHANGED <<mode, level, mif, conn, srv, work, ans, cls, timers, closed, cause, late, left>>

(* Stopping *)
Stop == /\ Running /\ Spend /\ want' = Zero
        /\ LET none == Live(conn) = {} IN
           mode' = (IF none THEN "stopped" ELSE "stopping") /\ closed' = none
        /\ UNCHANGED <<level, mif, conn, srv, work, ans, cls, timers, cause, late>>
WriteCls(c) == /\ ~Running /\ conn[c] = "open" /\ ~cls[c]
               /\ cls' = [cls EXCEPT ![c] = TRUE] /\ srv' = [srv EXCEPT ![c] = 0]
               /\ UNCHANGED <<mode, level, mif, conn, want, work, ans, timers, closed, cause, late, left>>
\* the handlers take too long. The channel stays open, they can still use it
GiveUp == /\ mode = "stopping" /\ Spend /\ mode' = "stopped"
          /\ closed' = Variant("giveUpCloses")
          /\ UNCHANGED <<level, mif, conn, want, srv, work, ans, cls, timers, cause, late>>

Step == \/ \E c \in Conn : \/ Dial(c) \/ Dialed(c) \/ DialFails(c) \/ Breaks(c) \/ CloseWait(c)
                           \/ Closed(c) \/ Send(c) \/ WriteAnswer(c) \/ WriteRdy(c) \/ Turn(c)
                           \/ WriteCls(c) \/ \E k \in {"good", "bad", "neutral"} : Answer(c, k)
        \/ Timer \/ SetLate \/ Stop \/ GiveUp \/ \E n \in 0..MaxMIF : SetMIF(n)
Next == /\ Step
        /\ tested' = IF mode # "testing" THEN FALSE ELSE tested \/ \E c \in Conn : work'[c] > work[c]
Spec == Init /\ [][Next]_vars
\* Taking turns is much slower than writing RDY and getting a message, so these get
\* their chance even if they are not possible all the time (SF)
Fair == /\ WF_step(Timer)
        /\ \A c \in Conn : /\ SF_step(Turn(c)) /\ SF_step(WriteRdy(c)) /\ SF_step(Send(c))
                           /\ WF_step(WriteAnswer(c)) /\ WF_step(Closed(c)) /\ WF_step(WriteCls(c))
                           /\ WF_step(CloseWait(c)) /\ SF_step(Answer(c, "good"))
                           /\ WF_step(Dialed(c) \/ DialFails(c))
FairSpec == Spec /\ Fair
Symmetry == Permutations(Conn)

(* What must always be true *)
TypeOK == /\ mode \in {"flowing", "waiting", "testing", "stopping", "stopped"}
          /\ level \in 0..MaxLevel /\ mif \in 0..MaxMIF
          /\ conn \in [Conn -> {"none", "dialing", "open", "closing"}]
          /\ \A c \in Conn : want[c] \in 0..MaxMIF /\ srv[c] \in 0..MaxMIF /\ work[c] \in 0..MaxMIF
LevelFits == Running => (level = 0 <=> mode = "flowing")
\* never decide on more than is allowed
WithinBudget == Total(want) <= Budget(mode, mif)
\* and never on less, so nothing gets lost
UsesBudget == Running /\ Open(conn) # {} => Sum(want, Open(conn)) = Budget(mode, mif)
OnlyOpen == \A c \in Conn : want[c] > 0 => conn[c] = "open"
WaitingIsQuiet == mode = "waiting" => Total(want) = 0
\* after a message failed, that connection gets no other one until the test
NoneAfterFailure == \A c \in Conn : mode = "waiting" /\ cause = c /\ ~ans[c] => srv[c] = 0
\* sending on a closed channel panics
NoPanic == closed => \A c \in Conn : conn[c] \notin {"open", "closing"} /\ work[c] = 0
\* so a timer needs no number to tell whether it is an old one
OneTimer == timers <= 1 /\ (mode = "waiting" => timers = 1)

(* Not rules: these have to be broken, which shows that the model gets there *)
NeverHighest == ~(mode = "testing" /\ level = MaxLevel)
NeverOldAnswer == ~(mode = "testing" /\ \E c \in Conn : work[c] > 0 /\ want[c] = 0)
NeverOverMIF == Total(work) <= mif
NeverStopsInBackoff == ~(mode = "stopping" /\ timers > 0)
\* an old message, not the test, ends the backoff
NeverOldEndsIt == [][mode = "testing" /\ mode' = "flowing" => tested]_vars
NeverDialedLate == ~(closed /\ \E c \in Conn : conn[c] = "dialing")

(* What must happen at some time, or never *)
StopIsFinal == [][(mode = "stopped" => mode' = "stopped")
                  /\ (mode = "stopping" => mode' \in {"stopping", "stopped"})]_vars
\* a level needs a whole wait
OneStepPerWait == [][level' # level => mode \in {"flowing", "testing"} /\ mode' \in {"flowing", "waiting"}]_vars
Stops == mode = "stopping" ~> mode = "stopped" /\ closed
WaitEnds == mode = "waiting" ~> mode # "waiting"
Recovers == <>[](Running /\ mif > 0 /\ \E c \in Busy : conn[c] = "open") => <>[](mode = "flowing")
NoStarving == \A c \in Conn :
  <>[](Running /\ mif > 0 /\ conn[c] = "open") => []<>(srv[c] > 0)
Pauses == <>[](Running /\ mif = 0) => <>[](Total(srv) = 0 /\ Total(work) = 0)
===============================================================================

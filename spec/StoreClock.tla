---------------------------- MODULE StoreClock ----------------------------
EXTENDS Integers

\* Two concurrent workers. A wall sample can jump to any tick on every
\* call, including after failover. Committed data survives. Time and
\* disjoint payer operations can overlap. Conflicting operations hold
\* their logical locks from Start through Finish, even for absent keys.
CONSTANT Mode
Workers == 1..2
Payers == {"A", "B"}
Ticks == 0..2
Ops == IF Mode = "Disjoint" THEN {"A","B"}
       ELSE {"time", "A", "B", "both", "reserve", "collect", "calendar"}
Locks(op) == CASE op \in {"time", "idle"} -> {}
               [] op = "both" -> Payers
               [] op = "B" -> {"B"}
               [] OTHER -> {"A"}
Max(a,b) == IF a >= b THEN a ELSE b
Zeros == [i \in Workers |-> 0]

\* One ID issued at 0. First use is legal before tick 2. A one-tick
\* lease can expire before receipt eviction. The published calendar
\* window [0,2) stays stored until a successor is available.
VARIABLES slots, localTime, floor, deadline, busy, at, early, publish
\* History variables below are never consulted by the implementation.
VARIABLES high, backwards, admitted, duplicate, expired, revived, ended, reopened
storage == <<slots,localTime,floor,deadline>>
pending == <<busy,at,early,publish>>
history == <<high,backwards,admitted,duplicate,expired,revived,ended,reopened>>
vars == <<storage,pending,history>>

Init ==
    /\ slots = Zeros /\ localTime = [p \in Payers |-> 0] /\ floor = 0
    /\ deadline = 0
    /\ busy = [i \in Workers |-> "idle"] /\ at = Zeros
    /\ early = [i \in Workers |-> -1]
    /\ publish = [i \in Workers |-> FALSE]
    /\ high = 0 /\ backwards = FALSE
    /\ admitted = FALSE /\ duplicate = FALSE
    /\ expired = FALSE /\ revived = FALSE
    /\ ended = FALSE /\ reopened = FALSE

\* A cleanup floor only advances on reclamation. Stripes instead
\* publish each observed advance in one of two permanent rows.
Durable == Mode \in {"Single","Stripes","Early"}
Row(i) == IF Mode = "Single" THEN 1 ELSE i
Committed == Max(slots[1],slots[2])
ReadClock(op,wall) ==
    IF Durable THEN Max(wall,Committed)
    ELSE Max(Max(wall,floor),Max(IF "A" \in Locks(op) THEN localTime["A"] ELSE 0,
                                  IF "B" \in Locks(op) THEN localTime["B"] ELSE 0))

\* Fault: retain a sample taken before acquiring the receipt lock.
PreRead(i,wall) ==
    /\ Mode = "Early" /\ busy[i] = "idle" /\ early[i] = -1
    /\ early' = [early EXCEPT ![i] = ReadClock("reserve",wall)]
    /\ UNCHANGED <<storage,busy,at,publish,history>>

Start(i,op,wall) ==
    /\ busy[i] = "idle"
    /\ early[i] = -1 \/ op = "reserve"
    /\ \A j \in Workers : Locks(busy[j]) \cap Locks(op) = {}
    /\ LET t == IF early[i] >= 0 THEN early[i] ELSE ReadClock(op,wall)
       IN /\ at' = [at EXCEPT ![i] = t]
          /\ publish' = [publish EXCEPT ![i] = (Durable /\ t > Committed)]
          \* Compare against completed operations only. Two overlapping
          \* operations on independent payers can finish in either order.
          /\ backwards' = (backwards \/ t < high)
    /\ busy' = [busy EXCEPT ![i] = op]
    /\ early' = [early EXCEPT ![i] = -1]
    /\ UNCHANGED <<storage,high,admitted,duplicate,expired,revived,ended,reopened>>

Finish(i) ==
    /\ busy[i] # "idle"
    /\ LET op == busy[i]
           t == at[i]
           drop == op = "collect" /\ t >= 2
           accept == op = "reserve" /\ deadline = 0 /\ t < 2
           live == op = "reserve" /\ deadline > t
       IN /\ deadline' = IF drop THEN 0 ELSE IF accept THEN t+1 ELSE deadline
          /\ slots' = IF publish[i]
                      THEN [slots EXCEPT ![Row(i)] = Max(@,t)] ELSE slots
          /\ localTime' = IF Durable THEN localTime
                ELSE [p \in Payers |-> IF drop /\ p = "A" THEN 0
                     ELSE IF p \in Locks(op) THEN t ELSE localTime[p]]
          /\ floor' = IF Mode \in {"Cleanup","Disjoint"} /\ drop THEN Max(floor,t) ELSE floor
          /\ high' = Max(high,t)
          /\ duplicate' = (duplicate \/ (accept /\ admitted))
          /\ admitted' = (admitted \/ accept)
          /\ expired' = (expired \/ (op = "reserve" /\ deadline > 0 /\ t >= deadline))
          /\ revived' = (revived \/ (live /\ expired))
          /\ ended' = (ended \/ (op = "calendar" /\ t >= 2))
          /\ reopened' = (reopened \/ (op = "calendar" /\ ended /\ t < 2))
    /\ busy' = [busy EXCEPT ![i] = "idle"]
    /\ at' = [at EXCEPT ![i] = 0]
    /\ publish' = [publish EXCEPT ![i] = FALSE]
    /\ UNCHANGED <<early,backwards>>

Next == \E i \in Workers :
    \/ Finish(i)
    \/ \E wall \in Ticks : PreRead(i,wall) \/ (\E op \in Ops : Start(i,op,wall))
Spec == Init /\ [][Next]_vars
Monotone == ~backwards
AtMostOnce == ~duplicate
LeaseStaysExpired == ~revived
WindowStaysClosed == ~reopened
=============================================================================

--------------------------- MODULE Policies ---------------------------
EXTENDS Integers, FiniteSets

\* Three leases each reserve two units on three meters and one slot.
\* The same usage report settles all four. An abandoned lease expires.
CONSTANTS CrossRefund, LateDispatch
Ids == 1..3
New == -2
Open == -1
VARIABLES worker, now, opened, state, credits, tokens, refill, window, slots
vars == <<worker, now, opened, state, credits, tokens, refill, window, slots>>
Live == {r \in Ids : state[r] = Open}
Due(r) == now >= opened[r] + 2
Current(r) == opened[r] \div 3 = now \div 3

Init ==
    /\ worker = [r \in Ids |-> "idle"]
    /\ now = 0 /\ opened = [r \in Ids |-> 0]
    /\ state = [r \in Ids |-> New]
    /\ credits = 5 /\ tokens = 4 /\ refill = 0 /\ window = 4 /\ slots = 2

Reserve(r) ==
    /\ worker' = [worker EXCEPT ![r] = "ready"]
    /\ state[r] = New /\ now < 6
    /\ credits >= 2 /\ tokens >= 2 /\ window >= 2 /\ slots > 0
    /\ opened' = [opened EXCEPT ![r] = now]
    /\ state' = [state EXCEPT ![r] = Open]
    /\ credits' = credits - 2 /\ tokens' = tokens - 2
    /\ window' = window - 2 /\ slots' = slots - 1
    /\ UNCHANGED <<now, refill>>

\* A worker knows the deadline even if it never hears about the sweep.
\* Record any unsafe dispatch so the invariant can inspect the transition.
Dispatch(r) ==
    /\ worker[r] = "ready" /\ (LateDispatch \/ ~Due(r))
    /\ worker' = [worker EXCEPT ![r] = IF r \in Live THEN "sent" ELSE "stale"]
    /\ UNCHANGED <<now, opened, state, credits, tokens, refill, window, slots>>

\* Cancellation before dispatch costs zero. An interrupted dispatch
\* can cost one or both units. A sweep retains both and cannot revoke
\* the worker's local handle.
Close(r, used) ==
    /\ r \in Live
    /\ IF Due(r) THEN used = 2
       ELSE IF worker[r] = "ready" THEN used = 0 ELSE used \in 1..2
    /\ worker' = [worker EXCEPT ![r] = IF Due(r) /\ @ = "ready" THEN @ ELSE "idle"]
    /\ state' = [state EXCEPT ![r] = used]
    /\ credits' = credits + 2 - used /\ tokens' = tokens + 2 - used
    /\ window' = IF Current(r) \/ CrossRefund THEN window + 2 - used ELSE window
    /\ slots' = slots + 1
    /\ UNCHANGED <<now, opened, refill>>

Tick ==
    /\ now < 8 /\ now' = now + 1
    /\ window' = IF now' % 3 = 0 THEN 4 ELSE window
    /\ LET add == IF tokens + 2 * Cardinality(Live) < 4 THEN 1 ELSE 0
       IN /\ tokens' = tokens + add /\ refill' = refill + add
    /\ UNCHANGED <<worker, slots, state, credits, opened>>

Sweep(r) == Due(r) /\ Close(r, 2)
Next == Tick \/ (\E r \in Ids : Reserve(r) \/ Dispatch(r) \/ (\E u \in 0..2 : Close(r,u)))
        \/ (now = 8 /\ Live = {} /\ UNCHANGED vars)
Spec == Init /\ [][Next]_vars /\ WF_vars(Tick) /\ (\A r \in Ids : WF_vars(Sweep(r)))
Released == \A r \in Ids : (r \in Live) ~> (r \notin Live)

\* Reconstruct spending independently from per-lease history.
Debit(r) == CASE state[r] = New -> 0 [] r \in Live -> 2 [] OTHER -> state[r]
ThisWindow(r) == IF Current(r) THEN Debit(r) ELSE 0
NoReleasedDispatch == \A r \in Ids : worker[r] # "stale"
Safe ==
    /\ credits = 5 - Debit(1) - Debit(2) - Debit(3)
    /\ tokens = 4 + refill - Debit(1) - Debit(2) - Debit(3)
    /\ window = 4 - ThisWindow(1) - ThisWindow(2) - ThisWindow(3)
    /\ slots = 2 - Cardinality(Live)
    /\ tokens + 2 * Cardinality(Live) <= 4
    /\ credits >= 0 /\ tokens >= 0 /\ window >= 0 /\ slots >= 0
=============================================================================

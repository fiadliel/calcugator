--------------------------- MODULE Sliding ---------------------------
EXTENDS Integers

\* Three leases, a three-tick window and two-tick slices. Counters
\* aggregate reservations with the same expiry. Retain individual history
\* only for the exact oracle and the original timestamp of each refund.
CONSTANT RoundDown
Ids == 1..3
Capacity == 4
Period == 3
Width == 2
End(t) == Period + Width * ((t + (IF RoundDown THEN 0 ELSE Width-1)) \div Width)
New == -2
Open == -1
VARIABLES now, opened, state, counters
vars == <<now, opened, state, counters>>
Total == counters[3] + counters[5] + counters[7] + counters[9]

Init ==
    /\ now = 0 /\ opened = [r \in Ids |-> 0]
    /\ state = [r \in Ids |-> New]
    /\ counters = [t \in 0..9 |-> 0]

Reserve(r) ==
    /\ state[r] = New /\ now < 6 /\ Total + 2 <= Capacity
    /\ opened' = [opened EXCEPT ![r] = now]
    /\ state' = [state EXCEPT ![r] = Open]
    /\ counters' = [counters EXCEPT ![End(now)] = @ + 2]
    /\ UNCHANGED now

Close(r, used) ==
    /\ state[r] = Open /\ (now >= opened[r] + 4 => used = 2)
    /\ state' = [state EXCEPT ![r] = used]
    /\ counters' = IF End(opened[r]) <= now THEN counters
                   ELSE [counters EXCEPT ![End(opened[r])] = @ - (2 - used)]
    /\ UNCHANGED <<now, opened>>

Tick ==
    /\ now < 9 /\ now' = now + 1
    /\ counters' = [counters EXCEPT ![now'] = 0]
    /\ UNCHANGED <<opened, state>>

Next == Tick \/ (\E r \in Ids : Reserve(r) \/ (\E u \in 0..2 : Close(r,u)))
        \/ (now = 9 /\ UNCHANGED vars)

Debit(r) == CASE state[r] = New -> 0 [] state[r] = Open -> 2 [] OTHER -> state[r]
Exact(r) == IF opened[r] + Period > now THEN Debit(r) ELSE 0
Rounded(r,t) == IF t > now /\ End(opened[r]) = t THEN Debit(r) ELSE 0
Safe ==
    /\ Total <= Capacity
    /\ Exact(1) + Exact(2) + Exact(3) <= Total
    /\ \A t \in 0..9 : counters[t] = Rounded(1,t) + Rounded(2,t) + Rounded(3,t)
=============================================================================

--------------------------- MODULE Sliding ---------------------------
EXTENDS Integers

\* Three leases, a three- or four-tick window and two-tick slices. Counters
\* aggregate reservations with the same expiry. Retain individual history
\* only for the exact oracle and the original timestamp of each refund.
CONSTANTS RoundDown, Period, ShortRing
Ids == 1..3
Capacity == 4
Width == 2
End(t) == Period + Width * ((t + (IF RoundDown THEN 0 ELSE Width-1)) \div Width)
New == -2
Open == -1
VARIABLES now, opened, state, counters, ring
vars == <<now, opened, state, counters, ring>>
Last == Period + 6
Total == counters[Period] + counters[Period+2] + counters[Period+4] + counters[Last]
Size == (Period \div Width) + (IF ShortRing THEN 0 ELSE 1)
Slot(t) == ((t-Period) \div Width) % Size

Init ==
    /\ now = 0 /\ opened = [r \in Ids |-> 0]
    /\ state = [r \in Ids |-> New]
    /\ counters = [t \in 0..Last |-> 0]
    /\ ring = [i \in 0..(Size-1) |-> 0]

Reserve(r) ==
    /\ state[r] = New /\ now < 6 /\ Total + 2 <= Capacity
    /\ opened' = [opened EXCEPT ![r] = now]
    /\ state' = [state EXCEPT ![r] = Open]
    /\ counters' = [counters EXCEPT ![End(now)] = @ + 2]
    /\ ring' = [ring EXCEPT ![Slot(End(now))] = @ + 2]
    /\ UNCHANGED now

Close(r, used) ==
    /\ state[r] = Open /\ (now >= opened[r] + 4 => used = 2)
    /\ state' = [state EXCEPT ![r] = used]
    /\ counters' = IF End(opened[r]) <= now THEN counters
                   ELSE [counters EXCEPT ![End(opened[r])] = @ - (2 - used)]
    /\ ring' = IF End(opened[r]) <= now THEN ring
               ELSE [ring EXCEPT ![Slot(End(opened[r]))] = @ - (2 - used)]
    /\ UNCHANGED <<now, opened>>

Tick ==
    /\ now < Last /\ now' = now + 1
    /\ counters' = [counters EXCEPT ![now'] = 0]
    /\ ring' = IF counters[now'] > 0
               THEN [ring EXCEPT ![Slot(now')] = 0] ELSE ring
    /\ UNCHANGED <<opened, state>>

Next == Tick \/ (\E r \in Ids : Reserve(r) \/ (\E u \in 0..2 : Close(r,u)))
        \/ (now = Last /\ UNCHANGED vars)

Debit(r) == CASE state[r] = New -> 0 [] state[r] = Open -> 2 [] OTHER -> state[r]
Exact(r) == IF opened[r] + Period > now THEN Debit(r) ELSE 0
Rounded(r,t) == IF t > now /\ End(opened[r]) = t THEN Debit(r) ELSE 0
RingMatches ==
    /\ \A t \in Period..Last : counters[t] > 0 => ring[Slot(t)] = counters[t]
    /\ \A i \in 0..(Size-1) : ring[i] # 0 =>
        \E t \in Period..Last : Slot(t) = i /\ counters[t] = ring[i]
Safe ==
    /\ Total <= Capacity
    /\ Exact(1) + Exact(2) + Exact(3) <= Total
    /\ \A t \in 0..Last : counters[t] = Rounded(1,t) + Rounded(2,t) + Rounded(3,t)
=============================================================================

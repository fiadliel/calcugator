----------------------------- MODULE Calendar -----------------------------
EXTENDS Integers

\* Two versions of one zone, one cadence and one tick of tolerance.
\* A's second period ends at 6. B still sees that period until 8.
CONSTANT Fault
Rules == {"A", "B"}
Periods == 1..4
Edges == [A |-> <<0,3,6,9,12>>, B |-> <<0,4,8,10,13>>]
Start(p,i) == Edges[p][i]
End(p,i) == Edges[p][i+1]
Tolerance == 1
Leases == 1..2
Capacity == 2

\* prior and admitted are history for the checks only. The store uses
\* admission timestamps to decide whether a hold can affect the balance.
VARIABLES now, window, prior, free, status, opened, admitted
vars == <<now, window, prior, free, status, opened, admitted>>
Active == window.start <= now /\ now < window.stop

Init ==
    /\ now = 0
    /\ window = [id |-> 0, start |-> 0, stop |-> 0, rule |-> "A"]
    /\ prior = [id |-> 0, stop |-> 0, at |-> 0]
    /\ free = 0
    /\ status = [r \in Leases |-> "new"]
    /\ opened = [r \in Leases |-> 0]
    /\ admitted = [r \in Leases |-> 0]

\* Atomic publication, including delayed proposals from either publisher.
\* Losing retries and rejected proposals leave the store unchanged.
Publish(p,i) ==
    /\ i > window.id \/ (Fault = "Reopen" /\ i = window.id)
    /\ now >= window.stop \/ Fault = "Early"
    /\ now < End(p,i)
    /\ IF window.id = 0 THEN Start(p,i) <= now
       ELSE /\ Start(p,i) <= now + Tolerance \/ Fault = "Wide"
            /\ Fault # "Adjacent" \/ i = window.id + 1
    /\ LET start == IF Start(p,i) < window.stop THEN window.stop
                    ELSE IF Start(p,i) > now THEN now ELSE Start(p,i)
       IN window' = [id |-> i, start |-> start, stop |-> End(p,i), rule |-> p]
    /\ prior' = [id |-> window.id, stop |-> window.stop, at |-> now]
    /\ free' = Capacity
    /\ UNCHANGED <<now, status, opened, admitted>>

\* On demand, propose the local period, or its successor when a different
\* publisher's stored end has already passed for that same logical ID.
Local(p) == CHOOSE i \in Periods : Start(p,i) <= now /\ now < End(p,i)
Proposal(p) ==
    IF Local(p) = window.id /\ Fault # "Stuck" THEN Local(p) + 1 ELSE Local(p)
Auto(p) ==
    /\ ~Active
    /\ Proposal(p) \in Periods
    /\ Publish(p, Proposal(p))

Reserve(r) ==
    /\ Active /\ status[r] = "new" /\ free > 0
    /\ status' = [status EXCEPT ![r] = "open"]
    /\ opened' = [opened EXCEPT ![r] = now]
    /\ admitted' = [admitted EXCEPT ![r] = window.id]
    /\ free' = free - 1
    /\ UNCHANGED <<now, window, prior>>

\* Each lease holds one unit for up to four ticks. Expiry charges it in
\* full. A late cancellation can arrive after another window was published.
Close(r, result) ==
    /\ status[r] = "open"
    /\ result = "charged" \/ now < opened[r] + 4
    /\ status' = [status EXCEPT ![r] = result]
    /\ LET current == Active /\ opened[r] >= window.start
       IN free' = IF result = "refunded" /\ (current \/ Fault = "Refund")
                  THEN free + 1 ELSE free
    /\ UNCHANGED <<now, window, prior, opened, admitted>>

Tick ==
    /\ now < 10 /\ now' = now + 1
    /\ UNCHANGED <<window, prior, free, status, opened, admitted>>

Next ==
    \/ Tick
    \/ \E p \in Rules, i \in Periods : Publish(p,i)
    \/ \E r \in Leases : Reserve(r) \/ Close(r,"charged") \/ Close(r,"refunded")
    \/ UNCHANGED vars

\* Auto is a subset of Publish. Fairness requires a continuously enabled
\* on-demand publisher to run. Time can stop at ANY tick, including expiry.
Spec == Init /\ [][Next]_vars /\ (\A p \in Rules : WF_vars(Auto(p)))

NoReopen == window.id = 0 \/ window.id > prior.id
NoEarlyReset == prior.at >= prior.stop
ValidWindow ==
    window.id # 0 =>
        /\ prior.stop <= window.start /\ window.start <= prior.at
        /\ prior.at < window.stop /\ window.stop = End(window.rule,window.id)
        /\ Start(window.rule,window.id) <= prior.at + (IF prior.id = 0 THEN 0 ELSE Tolerance)

\* Recompute the amount owed by logical ID, independently of the store's
\* comparison of UTC instants. An expired balance is no longer observable.
Debit(r) == IF admitted[r] = window.id /\ status[r] \in {"open","charged"} THEN 1 ELSE 0
Accounting == Active => free = Capacity - Debit(1) - Debit(2)

\* A second healthy publisher must not hide a failure of the first one.
\* Every publisher with an admissible successor can make progress alone.
Ready(p) ==
    /\ ~Active
    /\ \E i \in Periods :
        /\ i > window.id /\ End(p,i) > now
        /\ Start(p,i) <= now + (IF window.id = 0 THEN 0 ELSE Tolerance)
CanAdvance == \A p \in Rules : Ready(p) => ENABLED Auto(p)
Progress == (~Active) ~> Active
=============================================================================

-------------------------- MODULE GrantSettlement ----------------------------
EXTENDS Integers, FiniteSets

\* A funded grant starts active. Three IDs each need one concurrency slot.
\* The third reserves zero credits, so its slot may outlive a final total.
CONSTANT Fault
Ids == 1..3
Debit(i) == IF i = 3 THEN 0 ELSE 2
InitialLimit == 4
MaxBalance == 7
CreationEnds == 2
ReplayEnds == 3

VARIABLES now, phase, cap, status, due, spent, held, slots, history, final, posted
vars == <<now, phase, cap, status, due, spent, held, slots, history, final, posted>>
Live == {i \in Ids : status[i] = "open"}
Receipts == {i \in Ids : status[i] \in {"open","done"}}
Remaining == cap - spent - held
Free == IF phase = "active" /\ Remaining > 0 THEN Remaining ELSE 0

\* Retain a verification history after physical eviction. The store uses
\* status, never history, to determine whether it can close a lease.
Init ==
    /\ now = 0 /\ phase = "active" /\ cap = InitialLimit
    /\ status = [i \in Ids |-> "new"] /\ due = [i \in Ids |-> 0]
    /\ spent = 0 /\ held = 0 /\ slots = 3
    /\ history = [i \in Ids |-> 0] /\ final = -1 /\ posted = -1

Reserve(i) ==
    /\ phase = "active" /\ status[i] = "new" /\ now < ReplayEnds
    /\ slots > 0
    /\ Debit(i) <= Free \/ (Fault = "IgnoreDebt" /\ spent > cap)
    /\ status' = [status EXCEPT ![i] = "open"]
    /\ due' = [due EXCEPT ![i] = now + 1]
    /\ held' = held + Debit(i) /\ slots' = slots - 1
    /\ UNCHANGED <<now, phase, cap, spent, history, final, posted>>

Publish ==
    /\ phase = "active" /\ cap = InitialLimit /\ cap' = 6
    /\ UNCHANGED <<now, phase, status, due, spent, held, slots, history, final, posted>>

\* Strict reports, verified overruns and expiry compete for one transition.
\* Invalid reports and rejected retries leave the entire state unchanged.
Finish(i, used) ==
    /\ i \in Live
    /\ IF now >= due[i] THEN used = Debit(i)
       ELSE used <= Debit(i) \/ Debit(i) > 0 \/ Fault = "ChargeZero"
    /\ held' = held - Debit(i)
    /\ spent + used + held' <= MaxBalance \/ Fault = "Overflow"
    /\ spent' = IF Fault = "Clamp" /\ spent + used > cap THEN cap ELSE spent + used
    /\ history' = [history EXCEPT ![i] = used]
    /\ slots' = slots + 1 /\ status' = [status EXCEPT ![i] = "done"]
    /\ UNCHANGED <<now, phase, cap, due, final, posted>>

Replay(i) ==
    /\ Fault = "Double" /\ status[i] = "done" /\ now < ReplayEnds
    /\ spent' = spent + history[i]
    /\ UNCHANGED <<now, phase, cap, status, due, held, slots, history, final, posted>>

Sweep(i) ==
    /\ status[i] = "done" /\ now >= ReplayEnds
    /\ status' = [status EXCEPT ![i] = "gone"]
    /\ UNCHANGED <<now, phase, cap, due, spent, held, slots, history, final, posted>>

\* The first call closes admission. Subsequent polls can observe a final
\* total before the last receipt disappears.
Finalize ==
    /\ phase \in {"active","draining"}
    /\ phase' = IF held = 0 THEN "final" ELSE "draining"
    /\ final' = IF held = 0 THEN spent ELSE -1
    /\ UNCHANGED <<now, cap, status, due, spent, held, slots, history, posted>>

\* The coordinator waits for durable confirmation before explicit retirement.
\* Model a successful handoff only. The store cannot verify this external step.
Post ==
    /\ phase = "final" /\ posted = -1 /\ posted' = final
    /\ UNCHANGED <<now, phase, cap, status, due, spent, held, slots, history, final>>

Retire ==
    /\ phase = "final" /\ (posted >= 0 \/ Fault = "AutoForget")
    /\ now >= CreationEnds /\ (Receipts = {} \/ Fault = "EarlyRetire")
    /\ phase' = "retired" /\ spent' = 0
    /\ UNCHANGED <<now, cap, status, due, held, slots, history, final, posted>>

Tick == /\ now < ReplayEnds /\ now' = now + 1
        /\ UNCHANGED <<phase, cap, status, due, spent, held, slots, history, final, posted>>
Expire(i) == now >= due[i] /\ Finish(i, Debit(i))
Next == Tick \/ Publish \/ Finalize \/ Post \/ Retire
        \/ (\E i \in Ids : Reserve(i) \/ Replay(i) \/ Sweep(i)
            \/ (\E u \in {0,1,2,5,6} : Finish(i,u)))
Spec == Init /\ [][Next]_vars /\ WF_vars(Tick) /\ WF_vars(Finalize)
        /\ WF_vars(Post) /\ WF_vars(Retire)
        /\ (\A i \in Ids : WF_vars(Expire(i)) /\ WF_vars(Sweep(i)))

Total == history[1] + history[2] + history[3]
Accounted ==
    /\ slots = 3 - Cardinality(Live)
    /\ held = 2 * Cardinality(Live \ {3})
    /\ spent = IF phase = "retired" THEN 0 ELSE Total
    /\ spent + held <= MaxBalance
    /\ IF phase = "active" /\ Total + held < cap
       THEN Free = cap - Total - held ELSE Free = 0
\* Check each successful admission against pre-transition history.
Admission == [][\A i \in Ids :
    (status[i] = "new" /\ status'[i] = "open") =>
    (phase = "active" /\ (Debit(i) = 0 \/ Total + held + Debit(i) <= cap))]_vars
FinalStable == final >= 0 => (final = Total /\ held = 0)
Handoff == phase = "retired" => (posted = Total /\ Receipts = {} /\ now >= CreationEnds)
EventuallyRetired == <>(phase = "retired")
=============================================================================

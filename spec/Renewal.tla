------------------------------ MODULE Renewal -------------------------------
EXTENDS Integers

\* One worker owns two attached leases, admitted one tick apart.
\* Both start with two ticks of lifetime. A heartbeat requests a TOTAL
\* lifetime for both leases. A partial reply never moves the other clock.
CONSTANT Fault
Ids == 1..2
Admitted(i) == i - 1
MaxLife == 4
Margin == 1
Later(a,b) == IF a > b THEN a ELSE b

VARIABLES now, due, known, best, held, stage, index, target, reply
vars == <<now, due, known, best, held, stage, index, target, reply>>

Init ==
    /\ now = 1
    /\ due = [i \in Ids |-> Admitted(i) + 2]
    /\ known = due /\ best = [i \in Ids |-> 2] /\ held = Ids
    /\ stage = "idle" /\ index = 1 /\ target = 0 /\ reply = 0

Begin ==
    /\ stage = "idle" /\ target' \in 2..MaxLife
    /\ stage' = "call" /\ index' = 1
    /\ UNCHANGED <<now, due, known, best, held, reply>>

\* best is history for the oracle only. Even before a sweep, equality
\* with the deadline is too late to extend a lease.
Commit ==
    /\ stage = "call" /\ index \in held
    /\ now < due[index] \/ (Fault = "Revive" /\ now = due[index])
    /\ due' = [due EXCEPT ![index] =
          IF Fault = "Relative" THEN Later(@, now + target)
          ELSE Later(@, Admitted(index) + target)]
    /\ best' = [best EXCEPT ![index] = Later(@, target)]
    /\ reply' = due'[index] /\ stage' = "reply"
    /\ UNCHANGED <<now, known, held, index, target>>

\* Deliver the absolute deadline even if time passed in transit.
Deliver ==
    /\ stage = "reply"
    /\ known' = IF Fault = "Partial" THEN [i \in Ids |-> reply]
                ELSE [known EXCEPT ![index] = reply]
    /\ stage' = IF index = 1 /\ now < reply THEN "call" ELSE "idle"
    /\ index' = 2 /\ reply' = 0
    /\ UNCHANGED <<now, due, best, held, target>>

\* Cancellation, rejection and lost replies all stop this attempt.
Stop ==
    /\ stage # "idle" /\ stage' = "idle" /\ reply' = 0
    /\ UNCHANGED <<now, due, known, best, held, target, index>>

Tick ==
    /\ now < MaxLife + 1 /\ now' = now + 1
    /\ UNCHANGED <<due, known, best, held, stage, index, target, reply>>
Sweep(i) ==
    /\ i \in held /\ now >= due[i] /\ held' = held \ {i}
    /\ UNCHANGED <<now, due, known, best, stage, index, target, reply>>

Next == Begin \/ Commit \/ Deliver \/ Stop \/ Tick \/ (\E i \in Ids : Sweep(i))
Spec == Init /\ [][Next]_vars /\ WF_vars(Tick)
        /\ (\A i \in Ids : WF_vars(Sweep(i)))

TargetBound == \A i \in Ids : due[i] = Admitted(i) + best[i] /\ best[i] <= MaxLife
Dispatchable == \A i \in Ids : known[i] > now + Margin
SafeDispatch == Dispatchable => (\A i \in Ids : i \in held /\ due[i] > now + Margin)
NoRevival == [][\A i \in Ids : now >= due[i] => due'[i] = due[i]]_vars
Reclaimed == <>(held = {})
=============================================================================

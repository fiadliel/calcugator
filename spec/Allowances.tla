----------------------------- MODULE Allowances -----------------------------
EXTENDS Integers, FiniteSets

\* Three overlapping steps for one session. Each costs up to two units.
\* A receipt can outlive a settled step. Expiry spends the full reservation.
CONSTANT Fault
Ids == 1..3
VARIABLES phase, revision, sealed, clock, steps, due, refs, spent
vars == <<phase, revision, sealed, clock, steps, due, refs, spent>>
Live == {i \in Ids : steps[i] = "open"}
Receipts == {i \in Ids : steps[i] \in {"open","done"}}
Free == IF phase = "active" THEN 4 + revision - spent - 2*Cardinality(Live) ELSE 0

Init ==
    /\ phase = "active" /\ revision = 0 /\ sealed = FALSE /\ clock = 0
    /\ steps = [i \in Ids |-> "new"] /\ due = [i \in Ids |-> 0]
    /\ refs = 0 /\ spent = 0

Reserve(i) ==
    /\ steps[i] = "new" /\ Free >= 2 /\ clock < 3
    /\ steps' = [steps EXCEPT ![i] = "open"]
    /\ due' = [due EXCEPT ![i] = clock + 1]
    /\ refs' = refs + 1
    /\ UNCHANGED <<phase, revision, sealed, clock, spent>>

Finish(i) ==
    /\ i \in Live
    /\ steps' = [steps EXCEPT ![i] = "done"]
    /\ spent' \in (IF clock >= due[i] THEN {spent + 2} ELSE spent..(spent + 2))
    /\ refs' = IF Fault = "Early" THEN refs - 1 ELSE refs
    /\ UNCHANGED <<phase, revision, sealed, clock, due>>

Sweep(i) ==
    /\ steps[i] = "done" /\ clock >= due[i] + 1
    /\ steps' = [steps EXCEPT ![i] = "gone"]
    /\ refs' = IF Fault = "Early" THEN refs ELSE refs - 1
    /\ UNCHANGED <<phase, revision, sealed, clock, due, spent>>

Publish ==
    /\ phase = "active" /\ revision < 2 /\ revision' = revision + 1
    /\ UNCHANGED <<phase, sealed, clock, steps, due, refs, spent>>

Close ==
    /\ phase = "active" /\ phase' = "closed" /\ sealed' = TRUE
    /\ UNCHANGED <<revision, clock, steps, due, refs, spent>>

Retire ==
    /\ phase = "closed" /\ refs = 0
    /\ phase' = IF Fault = "Forget" THEN "active" ELSE "retired"
    /\ spent' = 0 /\ revision' = 0
    /\ UNCHANGED <<sealed, clock, steps, due, refs>>

Tick == /\ clock < 4 /\ clock' = clock + 1
        /\ UNCHANGED <<phase, revision, sealed, steps, due, refs, spent>>
Drain == \E i \in Ids : Finish(i) \/ Sweep(i)
Next == Tick \/ Publish \/ Close \/ Retire \/ Drain \/ (\E i \in Ids : Reserve(i))
Spec == Init /\ [][Next]_vars /\ WF_vars(Tick) /\ WF_vars(Drain) /\ WF_vars(Retire)
NoResurrection == sealed => Free = 0
SafeRetirement == phase = "retired" => Receipts = {}
EventuallyRetired == sealed ~> (phase = "retired")
=============================================================================

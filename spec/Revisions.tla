--------------------------- MODULE Revisions ---------------------------
EXTENDS Integers

\* One stable payer, three leases. Compare lazy accounting with an eager
\* clock and an independent history of individual reservation outcomes.
CONSTANT Fault
Ids == 1..3
Versions == 1..4
Cap == <<4, 1, 5, 3>>
Rate == <<0, 0, 2, 1>>
Metered == <<TRUE, FALSE, TRUE, FALSE>>
Max(a,b) == IF a > b THEN a ELSE b
New == -2
Open == -1

VARIABLES now, revision, tick, spent, held, issued, result, current, restored
vars == <<now, revision, tick, spent, held, issued, result, current, restored>>

\* revision persists separately from the transient balance. current records
\* the latest published plan even if a faulty store forgets the revision.
Init ==
    /\ now = 0 /\ revision = 1 /\ tick = 0 /\ spent = 0 /\ held = 0
    /\ issued = [i \in Ids |-> 0] /\ result = [i \in Ids |-> New]
    /\ current = 1 /\ restored = 0

Due(v) == Max(0, spent - (now - tick) * Rate[v])
Free == Max(0, Cap[revision] - held - Due(revision))

\* Only settled usage can refill. A full refund closes a metered lease
\* without spending anything. Expiry always charges both units.
Debit(i) == IF result[i] < 0 THEN 0
            ELSE IF Metered[issued[i]] THEN result[i] ELSE 2
Outstanding(i) == IF result[i] = Open THEN 2 ELSE 0
Used == Debit(1) + Debit(2) + Debit(3) - restored
Reserved == Outstanding(1) + Outstanding(2) + Outstanding(3)

Tick ==
    /\ now < 4 /\ now' = now + 1
    /\ restored' = restored + IF Used < Rate[current] THEN Used ELSE Rate[current]
    /\ UNCHANGED <<revision, tick, spent, held, issued, result, current>>

\* Publish separately so a downgrade sticks even if admission would fail.
Publish(v) ==
    /\ v > revision
    /\ revision' = v /\ current' = Max(current, v)
    /\ tick' = now
    /\ LET due == Due(IF Fault = "Retroactive" THEN v ELSE revision)
       IN spent' = IF Fault = "Clamp" /\ due + held > Cap[v]
                   THEN Max(0, Cap[v] - held) ELSE due
    /\ UNCHANGED <<now, held, issued, result, restored>>

Reserve(i,v) ==
    /\ result[i] = New /\ (v = revision \/ (Fault = "Stale" /\ v < revision)) /\ Free >= 2
    /\ issued' = [issued EXCEPT ![i] = v]
    /\ result' = [result EXCEPT ![i] = Open]
    /\ held' = held + 2
    /\ UNCHANGED <<now, revision, tick, spent, current, restored>>

Close(i,actual) ==
    /\ result[i] = Open
    /\ LET v == IF Fault = "Reprice" THEN revision ELSE issued[i]
       IN spent' = Due(revision) + IF Metered[v] THEN actual ELSE 2
    /\ held' = held - 2 /\ tick' = now
    /\ result' = [result EXCEPT ![i] = actual]
    /\ UNCHANGED <<now, revision, issued, current, restored>>

Cleanup ==
    /\ held = 0 /\ Due(revision) = 0
    /\ tick' = now /\ spent' = 0
    /\ revision' = IF Fault = "Forget" THEN 1 ELSE revision
    /\ UNCHANGED <<now, held, issued, result, current, restored>>

Next == Tick \/ Cleanup \/ (\E v \in Versions : Publish(v) \/ (\E i \in Ids : Reserve(i,v)))
        \/ (\E i \in Ids, actual \in 0..2 : Close(i,actual)) \/ (now = 4 /\ UNCHANGED vars)

Admission == (\A i \in Ids : (result[i] = New /\ result'[i] = Open) =>
    (issued'[i] = current /\ Reserved + Used + 2 <= Cap[current]))
Fresh == [][Admission]_vars
CurrentPlan == revision = current
Conservation ==
    /\ Used >= 0 /\ Due(revision) = Used /\ held = Reserved
    /\ Free = Max(0, Cap[current] - Used - Reserved)
=============================================================================

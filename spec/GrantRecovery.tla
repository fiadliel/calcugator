-------------------------- MODULE GrantRecovery -----------------------------
EXTENDS BoundedGrants

\* clock is the namespace high-water mark. A replacement primary may
\* start behind it. Each tick observes wall time and persists max(clock,wall).
VARIABLE wall
state == <<vars, wall>>
Observe ==
    /\ wall < 4 /\ wall' = wall + 1
    /\ clock' = IF wall' > clock THEN wall' ELSE clock
    /\ UNCHANGED <<phase, revision, sealed, steps, due, refs, spent>>

\* Model any number of restarts with a slower local clock. The lost-clock
\* fault retains accounting but rolls back the namespace timestamp alone.
Recover ==
    /\ wall' \in 0..clock
    /\ clock' = IF Fault = "LostClock" THEN wall' ELSE clock
    /\ UNCHANGED <<phase, revision, sealed, steps, due, refs, spent>>

\* Losing an acknowledged marker is unsafe even with an intact clock.
LoseMarker ==
    /\ Fault = "LostWrite" /\ phase = "closed" /\ refs = 0
    /\ phase' = "absent"
    /\ UNCHANGED <<wall, revision, sealed, clock, steps, due, refs, spent>>

Local(action) == action /\ UNCHANGED wall
NextStep == Observe \/ Recover \/ LoseMarker \/
            Local(Create \/ Seal \/ Forget \/ Publish \/ Drain \/ (\E i \in Ids : Reserve(i)))
\* Eventually wall time catches up despite restarts.
RecoverySpec == (Start /\ wall = 0) /\ [][NextStep]_state
                /\ <>(clock = 4) /\ WF_state(Local(Drain)) /\ WF_state(Local(Forget))
=============================================================================

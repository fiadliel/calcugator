--------------------------- MODULE BoundedGrants ----------------------------
EXTENDS Allowances

\* A trusted issuer binds a never-reused ID to an exclusive creation cutoff.
\* Any number of copies can arrive at any time, even after store cleanup.
\* sealed records history for verification only. No store action reads it.
Cutoff == 2

Start ==
    /\ phase = "absent" /\ revision = 0 /\ sealed = FALSE /\ clock = 0
    /\ steps = [i \in Ids |-> "new"] /\ due = [i \in Ids |-> 0]
    /\ refs = 0 /\ spent = 0

\* Rejected deliveries and duplicate creates are stuttering steps.
\* Deadline validation and insertion are one store operation.
Create ==
    /\ phase = "absent"
    /\ \/ clock < Cutoff
       \/ (Fault = "Inclusive" /\ clock = Cutoff)
       \/ (Fault = "Reissue" /\ clock > Cutoff /\ clock < Cutoff + 2)
    /\ phase' = "active"
    /\ UNCHANGED <<revision, sealed, clock, steps, due, refs, spent>>

\* Closing a missing ID before first delivery also installs a marker.
\* After the cutoff, a late close of an absent ID leaves no marker.
Seal ==
    /\ phase' = IF phase = "absent" /\ clock >= Cutoff THEN "absent" ELSE "closed"
    /\ sealed' = TRUE
    /\ UNCHANGED <<revision, clock, steps, due, refs, spent>>

Forget ==
    /\ phase = "closed" /\ refs = 0
    /\ clock >= Cutoff \/ Fault = "DropMarker"
    /\ phase' = "absent" /\ revision' = 0 /\ spent' = 0
    /\ UNCHANGED <<sealed, clock, steps, due, refs>>

Rollback ==
    /\ Fault = "Rollback" /\ clock = Cutoff /\ clock' = Cutoff - 1
    /\ UNCHANGED <<phase, revision, sealed, steps, due, refs, spent>>

Advance == Tick \/ Create \/ Seal \/ Forget \/ Rollback \/ Publish \/ Drain
           \/ (\E i \in Ids : Reserve(i))
GrantSpec == Start /\ [][Advance]_vars
             /\ WF_vars(Tick) /\ WF_vars(Drain) /\ WF_vars(Forget)

NoReopen == sealed => phase # "active"
EmptyStore == phase = "absent" =>
              (Receipts = {} /\ refs = 0 /\ revision = 0 /\ spent = 0)
EventuallyGone == sealed ~> (phase = "absent")
StaysGone == [][(sealed /\ phase = "absent") => phase' = "absent"]_vars
\* Negate a useful witness to check that the model exercises late work.
NoLateWork == ~(phase = "active" /\ (\E i \in Live : due[i] > Cutoff))
=============================================================================

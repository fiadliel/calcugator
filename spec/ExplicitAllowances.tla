------------------------- MODULE ExplicitAllowances -------------------------
EXTENDS Allowances

\* One never-reused session ID. The issuer already authorized creation.
\* A delayed call may be the first delivery or a retry after a lost reply.
VARIABLES registry, pending
state == <<vars, registry, pending>>

Start ==
    /\ phase = "absent" /\ revision = 0 /\ sealed = FALSE /\ clock = 0
    /\ steps = [i \in Ids |-> "new"] /\ due = [i \in Ids |-> 0]
    /\ refs = 0 /\ spent = 0
    /\ registry = "live" /\ pending = FALSE

Send ==
    /\ registry = "live" /\ ~pending /\ pending' = TRUE
    /\ UNCHANGED <<vars, registry>>

\* Only a live grant can insert a missing row. An existing row wins.
\* Faults trust a preflight check before first creation or after retirement.
Deliver ==
    /\ pending /\ pending' = FALSE
    /\ phase' = IF phase = "absent" /\
                   (registry = "live" \/
                    (Fault = "LateFirst" /\ registry = "cancelled") \/
                    (Fault = "LateRetry" /\ registry = "revoked"))
                THEN "active" ELSE phase
    /\ spent' = IF Fault = "Reset" /\ phase = "active" THEN 0 ELSE spent
    /\ UNCHANGED <<registry, revision, sealed, clock, steps, due, refs>>

\* Cancel even if the quota store has never seen the session.
\* Both terminal registry states deny creation. Distinguish them for faults.
Revoke ==
    /\ registry = "live" /\ sealed' = TRUE
    /\ registry' = IF phase = "active" THEN "revoked" ELSE "cancelled"
    /\ phase' = IF phase = "active" THEN "closed" ELSE "absent"
    /\ UNCHANGED <<pending, revision, clock, steps, due, refs, spent>>

Forget ==
    /\ phase = "closed" /\ refs = 0
    /\ phase' = "absent" /\ revision' = 0 /\ spent' = 0
    /\ UNCHANGED <<registry, pending, sealed, clock, steps, due, refs>>

Local(action) == action /\ UNCHANGED <<registry, pending>>
Advance == Send \/ Deliver \/ Revoke \/ Forget \/
           Local(Tick \/ Publish \/ Drain \/ (\E i \in Ids : Reserve(i)))
ExplicitSpec == Start /\ [][Advance]_state
                /\ WF_state(Local(Tick)) /\ WF_state(Local(Drain)) /\ WF_state(Forget)

NoReopen == sealed => phase # "active"
EmptyStore == phase = "absent" =>
              (Receipts = {} /\ refs = 0 /\ revision = 0 /\ spent = 0)
RetryPreserves == [][(Deliver /\ phase = "active") => UNCHANGED vars]_state
EventuallyAbsent == sealed ~> (phase = "absent")
=============================================================================

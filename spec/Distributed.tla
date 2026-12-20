--------------------------- MODULE Distributed ---------------------------
EXTENDS Integers

\* Three unique reservation IDs. Requests 1 and 2 share a tenant.
\* A second tenant competes for the same global work units.
Ids == 1..3
Accounts == {"global", "a", "b"}
Tenant(r) == IF r = 3 THEN "b" ELSE "a"
Limit(a) == IF a = "global" THEN 4 ELSE 1
MaxDebit(r,a) == IF a = "global" THEN 2 ELSE IF Tenant(r) = a THEN 1 ELSE 0

\* FALSE is the protocol. TRUE is a deliberately unsafe comparison.
CONSTANTS RefundExpired, RejectStale
Issued(r) == IF r = 3 THEN 1 ELSE 0
Cutoff(r) == Issued(r) + 3
\* Keep the original result as history for the oracle after physical eviction.
VARIABLES now, forgotten

\* The store cannot see worker state. A worker can lose the reserve reply,
\* crash before/after dispatch, or leave a final report in the network.
VARIABLES record, worker, free, held, refilled
vars == <<record, worker, free, held, refilled, now, forgotten>>
Live(r) == record[r] \in {"open", "due"}
Closed(r) == record[r] \in {"expired", "settled"}

Init ==
    /\ now = 0 /\ forgotten = {}
    /\ record = [r \in Ids |-> "new"]
    /\ worker = [r \in Ids |-> "waiting"]
    /\ free = [a \in Accounts |-> Limit(a)]
    /\ held = [a \in Accounts |-> 0]
    /\ refilled = [a \in Accounts |-> 0]

\* A retry with the same ID and immutable payload reads the stored result.
\* Insufficient capacity leaves every payer untouched and permits a retry.
Reserve(r) ==
    /\ IF (record[r] = "new" \/ r \in forgotten)
          /\ now >= Issued(r) /\ (~RejectStale \/ now < Cutoff(r))
          /\ (\A a \in Accounts : free[a] >= MaxDebit(r,a))
          THEN /\ record' = [record EXCEPT ![r] = "open"]
               /\ free' = [a \in Accounts |-> free[a] - MaxDebit(r,a)]
               /\ held' = [a \in Accounts |-> held[a] + MaxDebit(r,a)]
          ELSE UNCHANGED <<record, free, held>>
    /\ UNCHANGED <<worker, refilled>>

Move(r, before, after) ==
    /\ worker[r] = before
    /\ worker' = [worker EXCEPT ![r] = after]
    /\ UNCHANGED <<record, free, held, refilled>>

Work(r) ==
    \/ /\ record[r] = "open"
       /\ \/ Move(r, "waiting", "ready")
          \/ Move(r, "ready", "sent")
          \/ Move(r, "ready", "skipped")
    \/ /\ Live(r)
       /\ \/ Move(r, "waiting", "lost")
          \/ Move(r, "ready", "lost")
    \* A provider may finish after expiry. Its report can still arrive.
    \/ Move(r, "sent", "crashed")
    \/ Move(r, "sent", "reported")
    \/ Move(r, "sent", "unknown")

\* A report costs one global unit and one tenant credit. An unknown
\* outcome costs the full cap. Expiry has no access to the report.
Refund(r,a,reason) ==
    CASE reason = "expired" -> IF RefundExpired THEN MaxDebit(r,a) ELSE 0
      [] worker[r] = "skipped" -> MaxDebit(r,a)
      [] worker[r] = "reported" /\ a = "global" -> 1
      [] OTHER -> 0

Close(r,reason) ==
    /\ record' = [record EXCEPT ![r] = reason]
    /\ held' = [a \in Accounts |-> held[a] - MaxDebit(r,a)]
    /\ free' = [a \in Accounts |-> free[a] + Refund(r,a,reason)]
    /\ UNCHANGED <<worker, refilled>>

\* Replays and late reports are read-only, including during cleanup lag.
Settle(r) ==
    /\ worker[r] \in {"reported", "skipped", "unknown"}
    /\ IF record[r] = "open" THEN Close(r,"settled") ELSE UNCHANGED vars

Expire(r) == /\ record[r] = "due"
             /\ Close(r,"expired")

\* One logical lease interval. Capacity stays held until the sweep.
Credit(a) == IF free[a] + held[a] < Limit(a) THEN 1 ELSE 0
Evict(r) ==
    /\ Closed(r) /\ now >= Cutoff(r) /\ r \notin forgotten
    /\ forgotten' = forgotten \cup {r}
    /\ UNCHANGED <<record, worker, free, held, refilled, now>>

Tick ==
    /\ now' = IF now < 4 THEN now + 1 ELSE now
    /\ UNCHANGED forgotten
    /\ record' = [r \in Ids |-> IF record[r] = "open" THEN "due" ELSE record[r]]
    /\ free' = [a \in Accounts |-> free[a] + Credit(a)]
    /\ refilled' = [a \in Accounts |-> refilled[a] + Credit(a)]
    /\ UNCHANGED <<worker, held>>

Next == Tick \/ (\E r \in Ids :
    \/ Evict(r)
    \/ /\ UNCHANGED <<now,forgotten>>
       /\ Reserve(r) \/ Work(r) \/ Expire(r)
          \/ (now < Cutoff(r) /\ r \notin forgotten /\ Settle(r)))
Spec == Init /\ [][Next]_vars /\ WF_vars(Tick)
        /\ (\A r \in Ids : WF_vars(Expire(r) /\ UNCHANGED <<now,forgotten>>) /\ WF_vars(Evict(r)))
Reclaimed == \A r \in Ids : Closed(r) ~> (r \in forgotten)
NoReopen == \A r \in forgotten : Closed(r)

\* Reconstruct obligations independently from the store's running balances.
Outstanding(r,a) == IF Live(r) THEN MaxDebit(r,a) ELSE 0
Charged(r,a) ==
    IF ~Closed(r) THEN 0
    ELSE IF record[r] = "expired" \/ worker[r] = "unknown" THEN MaxDebit(r,a)
    ELSE IF worker[r] = "skipped" THEN 0
    ELSE IF a = "global" \/ a = Tenant(r) THEN 1 ELSE 0

Safe ==
    /\ \A r \in Ids : record[r] = "settled" => worker[r] \in {"reported","skipped","unknown"}
    /\ \A a \in Accounts :
        /\ free[a] \in 0..Limit(a)
        /\ held[a] = Outstanding(1,a) + Outstanding(2,a) + Outstanding(3,a)
        /\ free[a] + held[a] <= Limit(a)
        /\ free[a] + held[a] + Charged(1,a) + Charged(2,a) + Charged(3,a)
           = Limit(a) + refilled[a]

\* Weaker than Safe. Ignore all uncertain work except a known dispatch
\* followed by worker death, and require only its minimum possible cost.
Minimum(r,a) ==
    IF worker[r] = "crashed" /\ (a = "global" \/ a = Tenant(r)) THEN 1 ELSE 0
CrashCovered == \A a \in Accounts :
    free[a] + Minimum(1,a) + Minimum(2,a) + Minimum(3,a) <= Limit(a) + refilled[a]

FinalIsStable == [][\A r \in Ids : Closed(r) => UNCHANGED record[r]]_vars
EventuallyClosed == \A r \in Ids : Live(r) ~> Closed(r)
=============================================================================

---------------------------- MODULE Checkpoint ----------------------------
EXTENDS Integers

\* Atomic, sequential calls. One tick is 20 seconds. An ID issued at 1
\* has a first-use cutoff at 4, between minute checkpoints 3 and 6.
CONSTANTS Step, EarlyDelete
Ticks == 0..6
Issued == 1
Cutoff == 4
Max(a,b) == IF a >= b THEN a ELSE b
Checkpoint(t) == t - (t % Step)

\* A loses its local time when its receipt is reclaimed. B represents
\* independent time observations, including issuance and empty reports.
\* Independent calendar and token keys retain their local times.
VARIABLES floor, payer, deadline, calendarAt, refillAt, minted
\* History for assertions only. Decisions never consult these variables.
VARIABLES high, admitted, expired, ended, violations
vars == <<floor,payer,deadline,calendarAt,refillAt,minted,high,admitted,expired,ended,violations>>

Init ==
    /\ floor = Checkpoint(Issued) /\ high = Issued
    /\ payer = 0 /\ calendarAt = 0 /\ deadline = 0 /\ refillAt = 0 /\ minted = 0
    /\ admitted = FALSE /\ expired = FALSE /\ ended = FALSE
    /\ violations = {}

Call(op,wall) ==
    LET onA == op \in {"reserve","sweep"}
        local == CASE onA -> payer
                   [] op = "token" -> refillAt
                   [] op = "calendar" -> calendarAt
                   [] OTHER -> 0
        t == Max(Max(wall,floor),local)
        checkpoint == Max(floor,Checkpoint(t))
        accept == op = "reserve" /\ deadline = 0 /\ Issued <= t /\ t < Cutoff
        open == op = "reserve" /\ deadline > t /\ t >= Issued
        drop == op = "sweep" /\ deadline > 0 /\ t >= Cutoff /\ (EarlyDelete \/ checkpoint >= Cutoff)
        Problems == {p \in {"duplicate","revival","reopen","future","late","staleLease"} :
            CASE p = "duplicate" -> accept /\ admitted
              [] p = "revival" -> open /\ expired
              [] p = "reopen" -> op = "calendar" /\ ended /\ t < 4
              [] p = "future" -> op = "reserve" /\ t < Issued
              [] p = "late" -> accept /\ high >= Cutoff
              [] p = "staleLease" -> open /\ high >= deadline}
    IN /\ floor' = checkpoint
       /\ payer' = IF drop THEN 0 ELSE IF onA THEN t ELSE payer
       /\ calendarAt' = IF op = "calendar" THEN t ELSE calendarAt
       /\ deadline' = IF drop THEN 0 ELSE IF accept THEN t+1 ELSE deadline
       /\ refillAt' = IF op = "token" THEN t ELSE refillAt
       /\ minted' = IF op = "token" THEN minted + t - refillAt ELSE minted
       /\ high' = Max(high,t)
       /\ admitted' = (admitted \/ accept)
       /\ expired' = (expired \/ (op \in {"reserve","sweep"} /\ deadline > 0 /\ t >= deadline))
       /\ ended' = (ended \/ (op = "calendar" /\ t >= 4))
       /\ violations' = violations \cup Problems

Next == \E wall \in Ticks, op \in {"reserve","sweep","calendar","token","time"} : Call(op,wall)
Spec == Init /\ [][Next]_vars
AtMostOnce == "duplicate" \notin violations
LocalSafety == /\ AtMostOnce /\ "revival" \notin violations
               /\ "reopen" \notin violations /\ minted <= high
IssuedUsable == "future" \notin violations
FirstUseBound == "late" \notin violations
DeadlineBound == "staleLease" \notin violations
=============================================================================

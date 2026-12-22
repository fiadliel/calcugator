--------------------------- MODULE BoundedTime ---------------------------
EXTENDS Integers

\* Atomic calls with arbitrary wall samples. The ID was issued at tick 1.
\* A tick represents 20 seconds. The lease belongs to A. B can act alone
\* or share a transaction with A. A time read touches neither key.
CONSTANTS Step, Guard, Lifetime
Ticks == 0..6
Keys == {"A","B"}
Issued == 1
Cutoff == 4
Max(a,b) == IF a >= b THEN a ELSE b
Round(t) == t - (t % Step)
VARIABLES floor, local, deadline, closed
\* The implementation cannot see high or the history flags.
VARIABLES high, bounded, ordered, timely, safeBudget, blocked, lostSettlement
vars == <<floor,local,deadline,closed,high,bounded,ordered,timely,safeBudget,
          blocked,lostSettlement>>

Init ==
    /\ floor = Round(Issued) /\ local = [k \in Keys |-> 0]
    /\ deadline = 0 /\ closed = FALSE /\ high = Issued
    /\ bounded = TRUE /\ ordered = TRUE /\ timely = TRUE /\ safeBudget = TRUE
    /\ blocked = FALSE /\ lostSettlement = FALSE

Call(op,wall) ==
    LET keys == CASE op = "time" -> {}
                  [] op = "both" -> Keys
                  [] op = "B" -> {"B"}
                  [] OTHER -> {"A"}
        a == IF "A" \in keys THEN local["A"] ELSE 0
        b == IF "B" \in keys THEN local["B"] ELSE 0
        t == Max(Max(wall,floor),Max(a,b))
        \* Use the checkpoint read at the start of this atomic call.
        \* Never publish the speculative upper bound as observed time.
        upper == Max(t,floor+Step-1)
        check == IF Guard THEN upper ELSE t
        actual == Max(t,high)
        first == op = "reserve" /\ deadline = 0 /\ t >= Issued
        admit == first /\ check < Cutoff /\ check < t+Lifetime
        replay == op = "reserve" /\ ~closed /\ check < deadline
        settle == op = "settle" /\ ~closed /\ check < deadline
        until == IF admit THEN t+Lifetime ELSE deadline
        remaining == until-check
    IN /\ floor' = Round(t)
       /\ local' = [k \in Keys |-> IF k \in keys THEN t ELSE local[k]]
       /\ deadline' = IF admit THEN until ELSE deadline
       /\ closed' = (closed \/ settle)
       /\ high' = actual
       /\ bounded' = (bounded /\ actual-t < Step /\ actual <= upper)
       /\ ordered' = (ordered /\ (\A k \in Keys : local'[k] >= local[k]))
       /\ timely' = (timely /\ (admit => actual < Cutoff)
                          /\ ((replay \/ settle) => actual < deadline))
       /\ safeBudget' = (safeBudget /\ ((admit \/ replay) =>
                              remaining > 0 /\ actual+remaining <= until))
       \* Show availability costs even on a non-regressing execution.
       /\ blocked' = (blocked \/ (first /\ wall >= high /\ t < Cutoff /\ ~admit))
       /\ lostSettlement' = (lostSettlement \/ (op = "settle" /\ ~closed /\
                              wall >= high /\ t < deadline /\ ~settle))

Next == \E wall \in Ticks, op \in {"time","A","B","both","reserve","settle"} : Call(op,wall)
Spec == Init /\ [][Next]_vars
Bound == bounded /\ ordered
Timely == timely
Dispatch == safeBudget
Available == ~blocked
CanSettle == ~lostSettlement
=============================================================================

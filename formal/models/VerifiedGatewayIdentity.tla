---- MODULE VerifiedGatewayIdentity ----
EXTENDS Naturals

Tokens == {"buyer", "merchant", "forged", "anonymous"}
Cacheable == {"buyer", "merchant"}
Principal(token) == CASE token = "buyer" -> 11 [] token = "merchant" -> 12 [] OTHER -> 0
Current(time) == time >= 1 /\ time < 3
Replies == {"active", "revoked", "unavailable", "quotaDenied"}
VARIABLES parsed, op, token, moment, reply, resolved, forwarded, enabled
vars == <<parsed, op, token, moment, reply, resolved, forwarded, enabled>>

Init ==
  /\ parsed = {}
  /\ op = "idle" /\ token = "anonymous"
  /\ moment = 1 /\ reply = "unavailable"
  /\ resolved = 0 /\ forwarded = 0 /\ enabled \in BOOLEAN

Resolve(t, now) ==
  LET hit == t \in parsed
      valid == Current(now) /\ (hit \/ t \in Cacheable)
  IN /\ op # "checking"
     /\ moment' = now /\ token' = t
     /\ reply' = "unavailable" /\ forwarded' = 0
     /\ resolved' = IF valid THEN Principal(t) ELSE 0
     /\ parsed' = IF valid /\ enabled THEN parsed \cup {t}
                  ELSE IF hit THEN parsed \ {t} ELSE parsed
     /\ op' = IF valid THEN "checking" ELSE "denied"
     /\ UNCHANGED enabled

Check(status, now) ==
  /\ op = "checking"
  /\ reply' = status /\ moment' = now
  /\ forwarded' = IF status = "active" /\ Current(now) THEN resolved ELSE 0
  /\ op' = IF forwarded' = 0 THEN "denied" ELSE "sent"
  /\ UNCHANGED <<parsed, token, resolved, enabled>>

Evict ==
  /\ parsed' = {}
  /\ UNCHANGED <<op, token, moment, reply, resolved, forwarded, enabled>>

Next ==
  \/ \E t \in Tokens, now \in 0..3 : Resolve(t, now)
  \/ \E status \in Replies, now \in 0..3 : Check(status, now)
  \/ Evict

UnavailableCannotForward ==
  [][(\E now \in 0..3 : Check("unavailable", now)) =>
     (op' = "denied" /\ forwarded' = 0 /\ UNCHANGED parsed)]_vars
VerifiedOnly == parsed \subseteq Cacheable /\ (~enabled => parsed = {})
QuotaFailureCannotForward == reply = "quotaDenied" => forwarded = 0 /\ op = "denied"
BoundIdentity == resolved # 0 => token \in Cacheable /\ resolved = Principal(token)
AttestationObservation ==
  op = "sent" => resolved = forwarded /\ resolved # 0 /\ reply = "active" /\ Current(moment)
NoCachedAuthority ==
  /\ (forwarded # 0) = (op = "sent")
  /\ op = "sent" => reply = "active" /\ Current(moment) /\ forwarded = Principal(token)
  /\ op = "checking" => forwarded = 0 /\ resolved # 0 /\ Current(moment)
FreshCheck == [][(op' = "sent" /\ op # "sent") => (op = "checking" /\ token = token')]_vars
ValidCheckForwards ==
  [][(op = "checking" /\ op' # op /\ reply' = "active" /\ Current(moment')) => forwarded' = resolved]_vars
====

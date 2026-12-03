---
title: "Failover without the control plane"
description: "How a shard fails over while the control plane is down, and how a broker that restarts during the outage starts."
---

## On Raft

Every shard is a Raft group of its copies, and the group elects its own
leader. The control plane is not on that path, so a leader that dies while
the control plane is down is replaced as soon as a majority of the copies is
running: with three copies, the two left elect one of themselves and keep
taking writes. Nothing needs turning on.

**A broker that restarts while the control plane is down** waits for it by
default before it opens any data. A shard with three copies keeps working
while the other two are up, and the restarted broker joins when the control
plane is back.

With
[`FELIX_START_WITHOUT_CONTROLPLANE=true`](/reference/environment-variables/#felix_start_without_controlplane)
it starts from what the control plane last told it, kept in its data
directory. In order:

1. While the control plane is down, it opens its storage and loads its
   streams, routes and peers' addresses from that saved copy. It runs no
   shard yet, so it does not vote, and it serves no client.
2. When the control plane answers, the broker first checks that its data
   directory is the one the control plane last registered and not a copy put
   back from a backup. A copy is caught here and the broker stops before it
   votes.
3. Once that passes and the broker has the control plane's current routes, it
   rejoins its shards' groups. It votes in their elections and catches up on
   whatever the leaders wrote while it was gone. A stream deleted while it was
   down is not in those routes, so it is never reopened.
4. It registers, and from then on serves clients. Until then its listeners
   take no connection and a request forwarded by another broker is refused
   and retried there.

What the switch saves is the start itself: a broker with a lot of data has
its storage open and checked by the time the control plane is back, instead
of starting that work only then. It never lets a restarted broker vote
before the control plane has checked it, so a failover that needs its vote
still waits for the control plane.

It starts this way only when the control plane is down rather than refusing
it, from the data directory the control plane last registered, after a
restart that keeps `/dev/shm`: the broker process restarting on the same
Linux machine without a reboot, or its container restarting inside a live
Kubernetes pod. A fresh container, a reboot and macOS wait for the control
plane. It also has to come back at its registered address, since peers learn
addresses only from the control plane. See
[Starting while the control plane is down](https://github.com/GetFelix/felix/blob/main/docs/control-plane.md#starting-while-the-control-plane-is-down).

## Fleet features

The 0.7.0 replica election, with its `joint_fence` and `replica_election` fleet
features and the `FELIX_INTERNAL_ELECTION` setting, is gone with the hybrid
engine. No broker reports the election capability, so the control plane refuses
to finalize either feature, and a variable that is set is ignored and reported
at start. See
[Retired variables](/reference/environment-variables/#retired-variables).

---
title: "Demo: Queue Semantics"
description: "Work distribution, redelivery after a crash, dead letters, and the duplicate cost of at-least-once."
---

## What this shows

A stream and a queue are the same log read two ways. `subscribe` pushes every
record to every subscriber and forgets it. A **consumer group** hands each record
to *one* consumer, waits to be told it was handled, and hands it to somebody else
if it is not.

The demo walks that difference through four acts and prints a ledger at the end,
so each claim comes with a number.

```bash
task demo:queues
```

## The four acts

**1. Work is distributed.** Two workers poll the same group. No offset is handed
to both: a claimed record is withheld from every other consumer while the claim
holds. `subscribe` would have given every job to both workers.

**2. A worker dies holding work.** It claims two jobs and vanishes without
acknowledging them. Polling again returns *nothing*: the claims are still live.
Once the visibility timeout lapses, another worker gets them, at
`attempts = 2`.

Nothing was lost, but the first worker did those jobs and the second did them
**again**:

> At-least-once promises no **loss**, and allows duplicates. A crash
> between finishing the work and acknowledging it looks the same as a
> crash before starting it, so the broker has to assume the worse of the two.

A consumer must be idempotent. `attempts > 1` is the signal it can key off.

**3. A job that always fails.** One job fails every time it is handled. It is
retried up to `max_attempts`, then dead-lettered. **The two jobs queued behind
it run anyway.** Without an attempt bound a poison record would be redelivered
for ever, and nothing behind it would run.

The dead-lettered record is untouched: it is still in the stream's log at its
offset, readable by an ordinary replay. A dead letter points at the record
instead of copying it, so nothing is duplicated and nothing is thrown away.

**4. The ledger.** The demo asserts `published = completed + dead-lettered`.
Every job is either finished or explicitly given up on.

## Why it has no sleeps

`RaftGroups::poll_below` takes the current time as an argument instead of
reading a clock, so the demo moves the visibility timeout forward itself. The output is
the same on every run, however loaded the machine is.

That also makes the demo a behavioural test, which is why `task demo:check`
runs it. Every guarantee narrated above is an assertion, and the demo exits
non-zero if one breaks.

## Notes

- The broker runs in-process over a temp directory, with no QUIC and no network.
- The group runs over a one-member stand-in for the shard's Raft group, which
  applies each group write as it is proposed. In a broker the same reader runs
  over the shard's Raft group, or over an in-memory stream's memory group.
- A broker started without `FELIX_DURABLE_STORAGE_DIR` serves no groups, not
  even on in-memory streams, and answers a poll with "this broker has no
  durable storage, so it serves no consumer groups".
- `max_attempts` is 3 here so the whole retry sequence fits on screen. The
  broker default is `FELIX_GROUP_MAX_ATTEMPTS`.

## What this does not show

- **One shard.** A group is bound to the shard the caller names, so consuming a
  multi-shard stream means polling each shard's group separately.
- **One broker.** A group's position and its dead-letter list replicate with the
  shard and survive a failover (see
  [Queues and Consumer Groups](/features/queues/#what-a-queue-does-not-promise)),
  but this demo runs a single in-process broker and does not show it.
- **No competing brokers.** Only the shard's leader serves its group. That is
  what stops two brokers handing out the same record, and it is why a poll is
  refused rather than forwarded when it reaches the wrong broker.

## See also

- [Queues and Consumer Groups](/features/queues/): the API and the rules
- [Projections](/architecture/projections/): how a cursor is a log
- [Semantics](/architecture/semantics/): where at-least-once sits

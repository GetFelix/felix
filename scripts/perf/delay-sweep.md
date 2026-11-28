# Delay sweep (causal profiling)

`FELIX_DELAY_INJECT=<stage>:<micros>[,...]` makes the broker spin for that
long each time a publish passes the named stage. Run the same cell with and
without a delay and compare. A stage whose delay barely moves the result is
not on the critical path, so speeding it up will not help. A stage whose delay
moves the result one for one is.

Measurement builds only (`meas/delay-inject`). Set it on the head side of a
paired gate run, through the gate's `head_env` input, and keep the base side
unset. Only paired runs are comparable.

## Where a delay runs

Each delay fires once per pass through the mark, on the task that reaches it.
Some marks are passed once per batch and some once per publish.

| Stage | Runs on | Fires per |
|---|---|---|
| `enqueued` | control stream task | publish job |
| `laned`, `handed`, `written`, `answered` | lane executor task | job / group / group / member |
| `dequeued`, `renewed`, `proposed` | shard propose task | drained batch |
| `append_begin` | openraft core (log append) | entry |
| `written` (log) | openraft core (log append) | append |
| `log_acked` | append, or the flush completion | append |
| `apply_begin` | state machine apply task | entry |
| `apply_end` | state machine apply task | apply run |
| `settled` | state machine apply task, under the batch tally lock | entry |
| `written_seen`, `admitted`, `majority_acked`, `committed` | publisher's task | batch |
| `turn`, `released`, `answer_ready` | publisher's task | batch |
| `ack_sent` | stream writer task | stream write |

`written` is marked twice, by the lane and by the log; a delay there runs at
both. A delay on a tokio worker holds the worker, so tasks queued behind it
wait too. That is part of the measurement, not noise.

## What to sweep first

Single node, RF 1, `batch = 1`, low concurrency, then the RF 3 cell:

1. `log_acked`, `apply_begin`, `turn`, `answer_ready`, `ack_sent`: the stages
   between the write and the ack, where the ledger shows most of the time.
2. Then `dequeued`, `proposed`, `append_begin`, `committed`, `released`.

Use `d` = 20, 50 and 100 us per stage, one stage per run, plus an unset run in
each pair.

## Reading it

For each stage, fit a line through (`d`, p50) and (`d`, p99):

    slope = (p50 at d - p50 at 0) / d

- slope near 1: on the critical path for every publish. Worth optimizing.
- slope near 0: off the path, or hidden behind a longer wait. Not worth it.
- slope above 1: the stage runs more than once per publish, or the delay
  holds a worker other work is waiting on. Check the "Fires per" column.
- For throughput, compare msg/s: a large drop at small `d` means the stage is
  serialized (one task, one lane, one lock).

With `FELIX_LATENCY_LEDGER=1` the ledger's `delay_inject` field lists each
delayed stage and how often it fired. Divide `fired` by completed publishes
to get passes per publish.

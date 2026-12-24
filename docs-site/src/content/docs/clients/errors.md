---
title: "Errors Across Clients"
description: "Every broker error code and retry class, and the exception or status each Felix client turns it into: Rust, Python, TypeScript, C#, Go and C."
---

A broker that refuses a request sends two things: a **code** that says what went wrong, and a **retry class** that says what the caller may do about it. This page shows what each client gives you for each of them, so you can write the same error handling in any language.

The [Error Codes Reference](/reference/error-codes/) explains each code, its cause and the detail reasons. This page maps them to client types.

## Act on the retry class first

Branch on the class, not the code. A client that does not know a newer code still knows the class.

| Retry class | What it means | Rust | Python | TypeScript | C# | Go | C |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `retry` | Nothing was applied. Send it again. | `BrokerError.retry == RetryClass::Retry` | `err.retry == "retry"` | `err.retry === "retry"`, `err.retryable` | `Broker.Retry == RetryClass.Retry` | `Retry()` gives `RetryNow` | `FELIX_RETRY_NOW` |
| `retry_after` | Nothing was applied. Wait, then send it again. | `RetryClass::RetryAfter`, and `detail.retry_after_ms` | `err.retry == "retry_after"`, `err.detail` | `err.retry === "retry_after"`, `err.detail` | `RetryClass.RetryAfter`, and `Broker.RetryAfter` | `RetryAfterPause`, and the pause | `FELIX_RETRY_AFTER`, and `retry_after_ms` |
| `redirect` | Nothing was applied. Another broker owns the shard. | `NotLeaderError`, or `RetryClass::Redirect` | `ShardUnavailableError` | `ShardUnavailableError` | `FelixStatus.ShardUnavailable`, `RetryClass.Redirect` | `ErrShardUnavailable` | `FELIX_STATUS_SHARD_UNAVAILABLE`, `FELIX_RETRY_REDIRECT` |
| `outcome_unknown` | It may have been applied. Resend only an idempotent request. | `outcome_unknown(&err)`, `AckLost` | `OutcomeUnknownError` | `OutcomeUnknownError` | `OutcomeUnknown` property | `ErrOutcomeUnknown`, `RetryIfIdempotent` | `FELIX_STATUS_OUTCOME_UNKNOWN` |
| `fatal` | Sending it again fails the same way. | `RetryClass::Fatal` | `err.retry == "fatal"` | `err.retry === "fatal"` | `RetryClass.Fatal` | `RetryFatal` | `FELIX_RETRY_FATAL` |

The clients retry `retry`, `retry_after` and `redirect` themselves before an error reaches you, so you only see what is left after that. See [Building Resilient Clients](/clients/resilient-clients/).

In C#, `IsRetryable` is true for `Connection`, `ShardUnavailable` and `Overloaded`. `NotFound` is not retryable there, even though the broker sends `not_found` with the `retry_after` class.

The C ABI reports one status per call, which folds the class in where it matters most. `felix_last_broker_error` gives the class and the code the broker sent, and C# has them as `FelixException.Broker` and Go as `Error.Broker`.

A publish that a client sends more than once reports `outcome_unknown` when any attempt may have been applied, even if the last one failed cleanly.

## Error codes

The Python and TypeScript exception names are the same, so they share a column.

The class column is the usual one. When the broker sends the class `outcome_unknown`, Python, TypeScript, C#, Go and C report that, whatever the code.

| Code | Usual class | Rust | Python and TypeScript | C# `FelixStatus` | Go | C status |
| --- | --- | --- | --- | --- | --- | --- |
| `unauthenticated` | `fatal` | `BrokerError`; `AuthError` when the handshake or the token source fails | `AuthError` | `Auth` | `ErrAuth` | `FELIX_STATUS_AUTH` |
| `forbidden` | `fatal` | `BrokerError` | `AuthError` | `Auth` | `ErrAuth` | `FELIX_STATUS_AUTH` |
| `revoked` | `fatal` | `BrokerError` | `AuthError` | `Auth` | `ErrAuth` | `FELIX_STATUS_AUTH` |
| `not_found` | `retry_after` | `BrokerError` | `NotFoundError` | `NotFound` | `ErrNotFound` | `FELIX_STATUS_NOT_FOUND` |
| `invalid_request` | `fatal` | `BrokerError` | `FelixError` | `Error` | `ErrFailed` | `FELIX_STATUS_ERROR` |
| `shard_unavailable` | `retry` | `BrokerError` | `ShardUnavailableError` | `ShardUnavailable` | `ErrShardUnavailable` | `FELIX_STATUS_SHARD_UNAVAILABLE` |
| `not_leader` | `redirect` | `NotLeaderError` (a `Client` follows it) or `BrokerError` | `ShardUnavailableError` | `ShardUnavailable` | `ErrShardUnavailable` | `FELIX_STATUS_SHARD_UNAVAILABLE` |
| `quorum_timeout` | `outcome_unknown` | `BrokerError` | `OutcomeUnknownError` | `OutcomeUnknown` | `ErrOutcomeUnknown` | `FELIX_STATUS_OUTCOME_UNKNOWN` |
| `leadership_lost` | `outcome_unknown` | `BrokerError` | `OutcomeUnknownError` | `OutcomeUnknown` | `ErrOutcomeUnknown` | `FELIX_STATUS_OUTCOME_UNKNOWN` |
| `unacknowledged` | `outcome_unknown` | `BrokerError` | `OutcomeUnknownError` | `OutcomeUnknown` | `ErrOutcomeUnknown` | `FELIX_STATUS_OUTCOME_UNKNOWN` |
| `overloaded` | `retry_after` | `BrokerError` | `OverloadedError` | `Overloaded` | `ErrOverloaded` | `FELIX_STATUS_OVERLOADED` |
| `limit_exceeded` | `fatal`, or `retry_after` for a storage quota | `BrokerError` | `FelixError` | `Error` | `ErrFailed` | `FELIX_STATUS_ERROR` |
| `draining` | `retry` | `BrokerError` | `ConnectionError` | `Connection` | `ErrConnection` | `FELIX_STATUS_CONNECTION` |
| `internal` | `outcome_unknown` | `BrokerError` | `OutcomeUnknownError`, or `FelixError` when the broker sends another class | `OutcomeUnknown`, or `Error` | `ErrOutcomeUnknown`, or `ErrFailed` | `FELIX_STATUS_OUTCOME_UNKNOWN`, or `FELIX_STATUS_ERROR` |
| `storage` | `outcome_unknown` | `BrokerError` | `OutcomeUnknownError`, or `FelixError` when the broker sends another class | `OutcomeUnknown`, or `Error` | `ErrOutcomeUnknown`, or `ErrFailed` | `FELIX_STATUS_OUTCOME_UNKNOWN`, or `FELIX_STATUS_ERROR` |
| `stale_claim` | `fatal` | `BrokerError`; the record is delivered again | `FelixError` | `Error` | `ErrFailed` | `FELIX_STATUS_ERROR` |
| `stale_width` | `retry` | `BrokerError`; a `Client` re-asks the width itself | `FelixError` | `Error` | `ErrFailed` | `FELIX_STATUS_ERROR` |
| `feature_not_enabled` | `fatal` | `BrokerError` | `FelixError` | `Error` | `ErrFailed` | `FELIX_STATUS_ERROR` |
| `stream_has_commits` | `fatal`; `retry_after` while a commit is in flight | `BrokerError` | `FelixError` | `Error` | `ErrFailed` | `FELIX_STATUS_ERROR` |
| `below_baseline` | `fatal` | `BrokerError` | `FelixError` | `Error` | `ErrFailed` | `FELIX_STATUS_ERROR` |
| a code from a newer broker | the class sent | `BrokerError` with the unknown code | `FelixError` | `Error` | `ErrFailed` | `FELIX_STATUS_ERROR` |

In Rust every row is a `BrokerError` with `code`, `retry` and `detail`. Recover it with `err.downcast_ref::<BrokerError>()`. In Python and TypeScript every exception carries `code`, `retry` and `detail`, so you can read the broker's code even when the class is generic. C# has them on `FelixException.Broker`, Go on `Error.Broker`, and C from `felix_last_broker_error`.

Two refusals mean there is no room to store what you sent: `overloaded` with reason `disk_low`, and `limit_exceeded` with reason `storage_quota` or `namespace_storage_quota` (no broker sends the quota ones yet). Nothing was written. `detail` suggests a wait of 30 seconds, longer than the clients sleep on their own, so you hear at once and can drop, buffer or tell someone. An idempotent producer that was refused this way may send a different batch next, unless an earlier attempt at the refused one went unanswered.

## Errors that do not come from a code

These come from the client, before or after the broker is involved.

| Situation | Rust | Python and TypeScript | C# | Go | C |
| --- | --- | --- | --- | --- | --- |
| The broker is unreachable or the connection dropped | `SubscriptionLost` on a subscription; a `Client` reconnects | `ConnectionError` | `Connection` | `ErrConnection` | `FELIX_STATUS_CONNECTION` |
| A publish, commit, cache write or counter add was sent and its answer was lost | `AckLost` | `OutcomeUnknownError` | `OutcomeUnknown` | `ErrOutcomeUnknown` | `FELIX_STATUS_OUTCOME_UNKNOWN` |
| A start offset was trimmed or is past the tail | `SubscribeCursorError` | `CursorError` | `Cursor`, with `Cursor` details | `ErrCursor`, with `Error.Cursor` | `FELIX_STATUS_CURSOR` |
| An idempotent producer was refused | `PublishRefused` | `PublishRefusedError` with `reason` | n/a | `ErrFailed`, and the message says why | n/a |
| A subscription fell behind and records were dropped | `SubscriptionLagged` | n/a, the client resubscribes | `Lagged` on a range; otherwise n/a | `ErrLagged` on a range; otherwise n/a | `FELIX_STATUS_LAGGED` on a range; otherwise n/a |
| An in-memory stream subscription fell behind and records were dropped | `SubscriptionDropped` | `FelixError` | `Dropped` | `ErrDropped` | `FELIX_STATUS_DROPPED` |
| A commit was refused before it was sent | `CommitError` | `CommitError`, `NotOnOwningShardError`, `EventCountError` | `InvalidArgument` | `ErrInvalidArgument` | same |
| A bad argument | an `anyhow` error | `ValueError` in Python, `InvalidArgumentError` in TypeScript | `InvalidArgument` | `ErrInvalidArgument` | `FELIX_STATUS_INVALID_ARGUMENT` |
| The call was cancelled | the future is dropped | n/a | `OperationCanceledException` | `ErrCanceled`, and the context's error | `FELIX_STATUS_CANCELLED` |

C# raises one exception class, `FelixException`, and you read `Status`. Its `IsRetryable` is true for `Connection`, `ShardUnavailable` and `Overloaded`, and `OutcomeUnknown` is true for `FelixStatus.OutcomeUnknown`. The full status list is under [Status codes](/clients/c/#status-codes).

Go returns one type, `*felix.Error`. Test its class with `errors.Is(err, felix.ErrNotFound)` and read the retry class with `Retry`.

## Where each client documents it

- [Rust](/clients/rust/publishing/#errors-you-can-act-on)
- [Python](/clients/python/#errors-you-can-act-on)
- [TypeScript](/clients/typescript/#errors-you-can-act-on)
- [C#](/clients/csharp/#errors)
- [Go](/clients/go/#errors)
- [C](/clients/c/#status-codes)

namespace Felix;

/// <summary>A failure reported by the Felix client, typed by <see cref="Status"/>.</summary>
public sealed class FelixException : Exception
{
    /// <summary>Creates an exception for <paramref name="status"/>.</summary>
    public FelixException(FelixStatus status, string message)
        : base(message)
    {
        Status = status;
    }

    /// <summary>The class of the failure.</summary>
    public FelixStatus Status { get; }

    /// <summary>
    /// For <see cref="FelixStatus.Cursor"/>: where the reader can resume, and the head trim's
    /// headers when the floor is a trim's. Null for any other status.
    /// </summary>
    public CursorDetails? Cursor { get; private init; }

    /// <summary>
    /// What the broker said when it refused the call. Null when no broker did: a lost connection, an
    /// argument refused here, or a broker too old to send codes.
    /// </summary>
    public BrokerErrorDetails? Broker { get; private init; }

    /// <summary>
    /// For <see cref="FelixStatus.Lagged"/>: the first dropped offset. Subscribe again after the last event
    /// received, or from here if none was. Null for any other status.
    /// </summary>
    public long? ResumeFrom { get; private init; }

    /// <summary>
    /// Whether the same call can be tried again and nothing was applied: the
    /// broker was unreachable, the shard was moving, or the broker was shedding load.
    /// </summary>
    public bool IsRetryable =>
        Status is FelixStatus.Connection or FelixStatus.ShardUnavailable or FelixStatus.Overloaded;

    /// <summary>
    /// Whether a write may have been applied. Retry only if the write is idempotent.
    /// </summary>
    public bool OutcomeUnknown => Status == FelixStatus.OutcomeUnknown;

    /// <summary>
    /// For <see cref="FelixStatus.OutcomeUnknown"/>: whether that is because the call was cancelled, by its token
    /// or by disposing its handle. A <see cref="FelixProducer"/> goes on by itself with a batch whose call was
    /// cancelled, so do not publish it again. When this is false the producer waits for the same batch again.
    /// </summary>
    public bool WriteCancelled { get; internal init; }

    /// <summary>
    /// The exception a call reports for a native status: cancellation becomes
    /// <see cref="OperationCanceledException"/>, everything else a <see cref="FelixException"/>.
    /// </summary>
    internal static Exception FromStatus(int status, string? message, CancellationToken token = default)
    {
        var code = (FelixStatus)status;
        if (code == FelixStatus.Cancelled)
        {
            return new OperationCanceledException(message ?? "the call was cancelled", token);
        }

        // Read here, where the status is seen: the details are the calling thread's, valid in the
        // native callback or right after the call that returned the status.
        var cursor = code == FelixStatus.Cursor ? Native.NativeMethods.LastCursor() : null;
        var fromNative = !string.IsNullOrEmpty(message);
        return new FelixException(code, fromNative ? message! : $"felix call failed ({code})")
        {
            FromNative = fromNative,
            Cursor = cursor,
            Broker = Native.NativeMethods.LastBroker(),
            ResumeFrom = code == FelixStatus.Lagged ? Native.NativeMethods.LastLag() : null,
            WriteCancelled = code == FelixStatus.OutcomeUnknown && Native.NativeMethods.LastWriteWasCancelled(),
        };
    }

    /// <summary>Whether the message came from the native call rather than being made up here.</summary>
    internal bool FromNative { get; private init; }
}

/// <summary>What the broker says a caller may do after a refusal.</summary>
public enum RetryClass
{
    /// <summary>Nothing was applied; sending the request again is safe.</summary>
    Retry = 1,
    /// <summary>Nothing was applied; wait first, for <see cref="BrokerErrorDetails.RetryAfter"/> when given.</summary>
    RetryAfter = 2,
    /// <summary>Nothing was applied; another broker has to take the request. Safe to send again.</summary>
    Redirect = 3,
    /// <summary>It may have been applied. Send it again only if it is idempotent.</summary>
    OutcomeUnknown = 4,
    /// <summary>Sending it again will fail the same way.</summary>
    Fatal = 5,
}

/// <summary>A broker's refusal as it sent it.</summary>
/// <param name="Code">The error code, such as <c>invalid_request</c>. A newer broker can send one this library
/// does not know; <paramref name="Retry"/> still says what to do.</param>
/// <param name="Retry">What the caller may do.</param>
/// <param name="RetryAfter">How long the broker suggests waiting, when it did.</param>
/// <param name="Reason">More about the code, such as why a shard is unavailable, when the broker said.</param>
/// <param name="LimitBytes">The limit the request exceeded, when the broker named one.</param>
public sealed record BrokerErrorDetails(
    string Code,
    RetryClass Retry,
    TimeSpan? RetryAfter,
    string? Reason,
    long? LimitBytes);

/// <summary>Why a start offset was refused.</summary>
public enum CursorReason
{
    /// <summary>Retention or a head trim discarded the offset.</summary>
    TooOld,
    /// <summary>The offset is past the end of the stream.</summary>
    InFuture,
}

/// <summary>What a reader refused with <see cref="FelixStatus.Cursor"/> needs to recover.</summary>
/// <param name="Reason">Whether the offset was too old or not yet written.</param>
/// <param name="Requested">The offset that was asked for.</param>
/// <param name="Available">The nearest offset that would have worked: the oldest retained for
/// <see cref="CursorReason.TooOld"/>, the tail for <see cref="CursorReason.InFuture"/>.</param>
/// <param name="TrimHeaders">For <see cref="CursorReason.TooOld"/> below a head trim's floor, the headers the
/// trim was written with, so a reader can tell who trimmed past it. Null for a floor retention set.</param>
public sealed record CursorDetails(
    CursorReason Reason,
    long Requested,
    long Available,
    ReadOnlyMemory<byte>? TrimHeaders);

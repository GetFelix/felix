using System.Runtime.InteropServices;
using Felix.Native;

namespace Felix;

/// <summary>
/// A connection to a Felix cluster. Safe to use from several threads; disposing it
/// cancels its pending calls, and subscriptions made from it keep working until
/// they are disposed. Calls on a disposed client throw <see cref="ObjectDisposedException"/>; calls
/// pending when it is disposed fail with <see cref="OperationCanceledException"/>.
/// </summary>
public sealed partial class FelixClient : IAsyncDisposable, IDisposable
{
    private readonly FelixClientHandle handle;
    private readonly TokenSource? tokens;
    private int closed;

    /// <summary>The client's token source, null without a provider; a test hook.</summary>
    internal TokenSource? Tokens => tokens;

    internal FelixClient(FelixClientHandle handle, TokenSource? tokens = null)
    {
        this.handle = handle;
        this.tokens = tokens;
    }

    internal static unsafe NativeConnectOptions NativeOptionsOf(FelixClientOptions options) => new()
    {
        Size = (nuint)sizeof(NativeConnectOptions),
        Publishers = options.Publishers ? (byte)1 : (byte)0,
        Timestamps = options.Timestamps ? (byte)1 : (byte)0,
        ReconnectAttempts = (uint)(options.ReconnectAttempts ?? 0),
        ReconnectDeadlineMs = options.ReconnectDeadline is { } window ? (ulong)window.TotalMilliseconds : 0,
        ReconnectBackoffMs = options.ReconnectBackoff is { } first ? (ulong)first.TotalMilliseconds : 0,
        ReconnectMaxBackoffMs = options.ReconnectMaxBackoff is { } longest ? (ulong)longest.TotalMilliseconds : 0,
        DisableRecordHeaders = options.DisableRecordHeaders ? (byte)1 : (byte)0,
        AckOnCommit = options.AckOnCommit ? (byte)1 : (byte)0,
        NoPublishShardStreams = options.PublishShardStreams == 0 ? (byte)1 : (byte)0,
        ClientSubQueuePolicy = (int)(options.ClientSubQueuePolicy ?? 0),
        PublishSharding = (int)(options.PublishSharding ?? 0),
        ClientSubQueueCapacity = (uint)(options.ClientSubQueueCapacity ?? 0),
        BrokerSubQueueCapacity = (uint)(options.BrokerSubQueueCapacity ?? 0),
        PublishConnPool = (uint)(options.PublishConnPool ?? 0),
        PublishStreamsPerConn = (uint)(options.PublishStreamsPerConn ?? 0),
        PublishQueueDepth = (uint)(options.PublishQueueDepth ?? 0),
        PublishShardStreams = (uint)(options.PublishShardStreams ?? 0),
        CacheConnPool = (uint)(options.CacheConnPool ?? 0),
        CacheStreamsPerConn = (uint)(options.CacheStreamsPerConn ?? 0),
        EventConnPool = (uint)(options.EventConnPool ?? 0),
        ClusterConnPool = (uint)(options.ClusterConnPool ?? 0),
        ClusterStreamsPerConn = (uint)(options.ClusterStreamsPerConn ?? 0),
        EventRouterMaxPending = (uint)(options.EventRouterMaxPending ?? 0),
        PublishInflightBytes = (ulong)(options.PublishInflightBytes ?? 0),
        MaxFrameBytes = (ulong)(options.MaxFrameBytes ?? 0),
        EventConnRecvWindow = (ulong)(options.EventConnRecvWindow ?? 0),
        EventStreamRecvWindow = (ulong)(options.EventStreamRecvWindow ?? 0),
        EventSendWindow = (ulong)(options.EventSendWindow ?? 0),
        CacheConnRecvWindow = (ulong)(options.CacheConnRecvWindow ?? 0),
        CacheStreamRecvWindow = (ulong)(options.CacheStreamRecvWindow ?? 0),
        CacheSendWindow = (ulong)(options.CacheSendWindow ?? 0),
        ConnectTimeoutMs = options.ConnectTimeout is { } connect ? (ulong)connect.TotalMilliseconds : 0,
        FinishTimeoutMs = options.FinishTimeout is { } finish ? (ulong)finish.TotalMilliseconds : 0,
    };

    /// <summary>Connects to a cluster.</summary>
    /// <exception cref="FelixException">The connect failed.</exception>
    /// <exception cref="OperationCanceledException">The token was cancelled; no client is handed out.</exception>
    public unsafe static Task<FelixClient> ConnectAsync(FelixClientOptions options, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(options.Addrs);
        Arg.Text(options.TenantId, nameof(options.TenantId));
        Arg.OptionalText(options.Token, nameof(options.Token));
        if (string.IsNullOrEmpty(options.Token) && options.TokenProvider is null)
        {
            throw new ArgumentException("a token or a TokenProvider is required", nameof(options));
        }

        Arg.OptionalText(options.ServerName, nameof(options.ServerName));
        Arg.OptionalText(options.CaFile, nameof(options.CaFile));
        Arg.OptionalText(options.ClientCertFile, nameof(options.ClientCertFile));
        Arg.OptionalText(options.ClientKeyFile, nameof(options.ClientKeyFile));
        foreach (var addr in options.Addrs)
        {
            Arg.Text(addr, nameof(options.Addrs));
        }

        if (options.Addrs.Count == 0)
        {
            throw new ArgumentException("at least one broker address is required", nameof(options));
        }

        if (options.ReconnectAttempts is < 1)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "ReconnectAttempts must be at least 1");
        }

        if (options.ReconnectDeadline is { } deadline && (deadline < TimeSpan.FromMilliseconds(1) || deadline > TimeSpan.FromDays(365)))
        {
            throw new ArgumentOutOfRangeException(nameof(options), "ReconnectDeadline must be between 1 millisecond and one year");
        }

        var oneMs = TimeSpan.FromMilliseconds(1);
        var oneYear = TimeSpan.FromDays(365);
        if (options.ReconnectBackoff is { } backoff && (backoff < oneMs || backoff > oneYear))
        {
            throw new ArgumentOutOfRangeException(nameof(options), "ReconnectBackoff must be between 1 millisecond and one year");
        }

        if (options.ReconnectMaxBackoff is { } maxBackoff && (maxBackoff < oneMs || maxBackoff > oneYear))
        {
            throw new ArgumentOutOfRangeException(nameof(options), "ReconnectMaxBackoff must be between 1 millisecond and one year");
        }

        options.ValidateTuning();
        cancellationToken.ThrowIfCancellationRequested();
        var state = new CallState<FelixClientHandle>(cancellationToken);
        var tokens = options.TokenProvider is { } provider ? new TokenSource(provider) : null;
        int status;
        string? error;
        // The library reads these during the connect call and keeps neither.
        nint certFile = 0;
        nint keyFile = 0;
        try
        {
            var userData = state.Pin();
            // The library reads the struct during the call; its size says which fields we know.
            var native = NativeOptionsOf(options);
            // Either one alone goes through too: the library refuses it as an invalid argument.
            certFile = options.ClientCertFile is null ? 0 : Marshal.StringToCoTaskMemUTF8(options.ClientCertFile);
            keyFile = options.ClientKeyFile is null ? 0 : Marshal.StringToCoTaskMemUTF8(options.ClientKeyFile);
            native.ClientCertFile = certFile;
            native.ClientKeyFile = keyFile;

            if (tokens is not null)
            {
                native.TokenFetch = (nint)(delegate* unmanaged[Cdecl]<nint, nint, void>)&Callbacks.OnTokenFetch;
                native.TokenUserData = tokens.Pin();
                native.TokenRelease = (nint)(delegate* unmanaged[Cdecl]<nint, void>)&Callbacks.OnTokenRelease;
            }

            status = NativeMethods.felix_client_connect_with(
                string.Join(',', options.Addrs),
                options.TenantId,
                options.Token,
                options.ServerName,
                options.CaFile,
                options.Publishers || options.Timestamps || tokens is not null
                    || options.ReconnectAttempts is not null || options.ReconnectDeadline is not null
                    || options.ReconnectBackoff is not null || options.ReconnectMaxBackoff is not null
                    || options.DisableRecordHeaders || options.HasTuning
                    || certFile != 0 || keyFile != 0 ? &native : null,
                state.Cancel.Pointer,
                &Callbacks.OnConnect,
                userData);
            error = status != 0 ? NativeMethods.LastError() : null;
        }
        catch
        {
            // The call did not start, so token_release will never run.
            tokens?.Abandon();
            state.Abandon();
            throw;
        }
        finally
        {
            Marshal.FreeCoTaskMem(certFile);
            Marshal.FreeCoTaskMem(keyFile);
        }

        if (status != 0)
        {
            // Not OK: the library did not keep the token source, so token_release never runs.
            tokens?.Abandon();
            return Refused<FelixClient>(state, status, error);
        }

        return ConnectedAsync(state, tokens);
    }

    /// <summary>
    /// Publishes one record. Returns its log offset, or null when the stream has no
    /// log, <paramref name="ack"/> is <see cref="AckMode.None"/>, or the broker acknowledged before writing.
    /// </summary>
    /// <param name="key">Routes the record: records sharing a key share a shard and stay in order. Null means shard 0.</param>
    public unsafe Task<long?> PublishAsync(
        string tenant,
        string ns,
        string stream,
        ReadOnlyMemory<byte> payload,
        ReadOnlyMemory<byte>? key = null,
        AckMode ack = AckMode.PerMessage,
        Delivery delivery = Delivery.AtMostOnce,
        CancellationToken cancellationToken = default)
    {
        Arg.Text(tenant);
        Arg.Text(ns);
        Arg.Text(stream);
        cancellationToken.ThrowIfCancellationRequested();

        CallState<long?> state;
        int status;
        string? error;
        // The library copies the payload and key before the call returns.
        using (var pinnedPayload = payload.Pin())
        using (var pinnedKey = (key ?? default).Pin())
        using (var call = new HandleLease(handle))
        {
            byte empty = 0;
            var keyPointer = key is null ? null : key.Value.IsEmpty ? &empty : (byte*)pinnedKey.Pointer;
            state = new CallState<long?>(cancellationToken);
            try
            {
                var userData = state.Pin();
                status = NativeMethods.felix_client_publish(
                    call.Pointer,
                    tenant,
                    ns,
                    stream,
                    (byte*)pinnedPayload.Pointer,
                    (nuint)payload.Length,
                    keyPointer,
                    key is null ? 0 : (nuint)key.Value.Length,
                    (int)ack,
                    (int)delivery,
                    state.Cancel.Pointer,
                    &Callbacks.OnPublish,
                    userData);
                error = status != 0 ? NativeMethods.LastError() : null;
            }
            catch
            {
                state.Abandon();
                throw;
            }
        }

        return status != 0 ? Refused<long?>(state, status, error) : state.WaitAsync();
    }

    /// <summary>
    /// Publishes a batch to one shard as a unit. Returns each record's offset, in order,
    /// null where the broker reported none.
    /// </summary>
    /// <param name="key">Routes the batch; null means shard 0.</param>
    public unsafe Task<long?[]> PublishBatchAsync(
        string tenant,
        string ns,
        string stream,
        IReadOnlyList<ReadOnlyMemory<byte>> payloads,
        ReadOnlyMemory<byte>? key = null,
        AckMode ack = AckMode.PerBatch,
        CancellationToken cancellationToken = default)
    {
        Arg.Text(tenant);
        Arg.Text(ns);
        Arg.Text(stream);
        ArgumentNullException.ThrowIfNull(payloads);
        if (payloads.Count == 0)
        {
            throw new ArgumentException("a batch needs at least one record", nameof(payloads));
        }

        cancellationToken.ThrowIfCancellationRequested();

        var lengths = new nuint[payloads.Count];
        long total = 0;
        for (var i = 0; i < lengths.Length; i++)
        {
            lengths[i] = (nuint)payloads[i].Length;
            total += payloads[i].Length;
        }

        var data = new byte[total];
        var at = 0;
        foreach (var payload in payloads)
        {
            payload.Span.CopyTo(data.AsSpan(at));
            at += payload.Length;
        }

        CallState<long?[]> state;
        int status;
        string? error;
        using (var pinnedKey = (key ?? default).Pin())
        using (var call = new HandleLease(handle))
        fixed (byte* dataPointer = data)
        fixed (nuint* lengthPointer = lengths)
        {
            byte empty = 0;
            var keyPointer = key is null ? null : key.Value.IsEmpty ? &empty : (byte*)pinnedKey.Pointer;
            state = new CallState<long?[]>(cancellationToken);
            try
            {
                var userData = state.Pin();
                status = NativeMethods.felix_client_publish_batch(
                    call.Pointer,
                    tenant,
                    ns,
                    stream,
                    dataPointer,
                    lengthPointer,
                    (nuint)lengths.Length,
                    keyPointer,
                    key is null ? 0 : (nuint)key.Value.Length,
                    (int)ack,
                    state.Cancel.Pointer,
                    &Callbacks.OnBatch,
                    userData);
                error = status != 0 ? NativeMethods.LastError() : null;
            }
            catch
            {
                state.Abandon();
                throw;
            }
        }

        return status != 0 ? Refused<long?[]>(state, status, error) : state.WaitAsync();
    }

    /// <summary>
    /// Subscribes to one shard of a stream. Subscribe before publishing if the
    /// subscription must not miss the publish.
    /// </summary>
    public Task<FelixSubscription> SubscribeAsync(
        string tenant,
        string ns,
        string stream,
        uint shard,
        StartPosition start,
        CancellationToken cancellationToken = default) =>
        SubscribeAsync(tenant, ns, stream, shard, start, null, cancellationToken);

    /// <summary>
    /// Subscribes to the records of one shard of a durable stream from <paramref name="start"/> up to,
    /// and not including, <paramref name="end"/>. Once they are delivered the subscription ends with
    /// <see cref="FelixSubscription.CloseReason"/> at <see cref="CloseReason.ReachedEnd"/>. A range below
    /// the stream's tail is read from history; one past it follows live delivery and stops at
    /// <paramref name="end"/>.
    /// </summary>
    /// <remarks>
    /// A range is not followed to a new owner and does not resubscribe after falling behind. If it ends
    /// any other way, subscribe again from the offset after the last event.
    /// </remarks>
    public Task<FelixSubscription> SubscribeRangeAsync(
        string tenant,
        string ns,
        string stream,
        uint shard,
        StartPosition start,
        ulong end,
        CancellationToken cancellationToken = default) =>
        SubscribeAsync(tenant, ns, stream, shard, start, end, cancellationToken);

    private unsafe Task<FelixSubscription> SubscribeAsync(
        string tenant,
        string ns,
        string stream,
        uint shard,
        StartPosition start,
        ulong? end,
        CancellationToken cancellationToken)
    {
        Arg.Text(tenant);
        Arg.Text(ns);
        Arg.Text(stream);
        cancellationToken.ThrowIfCancellationRequested();

        CallState<FelixSubscriptionHandle> state;
        TokenSource? held;
        int status;
        string? error;
        using (var call = new HandleLease(handle))
        {
            state = new CallState<FelixSubscriptionHandle>(cancellationToken);
            // Before the call, so a Dispose racing the callback cannot cancel a fetch this handle needs.
            held = tokens?.Retain() == true ? tokens : null;
            try
            {
                var userData = state.Pin();
                status = end is { } bound
                    ? NativeMethods.felix_client_subscribe_range(
                        call.Pointer,
                        tenant,
                        ns,
                        stream,
                        shard,
                        start.Kind,
                        start.Offset,
                        bound,
                        state.Cancel.Pointer,
                        &Callbacks.OnSubscribe,
                        userData)
                    : NativeMethods.felix_client_subscribe(
                        call.Pointer,
                        tenant,
                        ns,
                        stream,
                        shard,
                        start.Kind,
                        start.Offset,
                        state.Cancel.Pointer,
                        &Callbacks.OnSubscribe,
                        userData);
                error = status != 0 ? NativeMethods.LastError() : null;
            }
            catch
            {
                held?.ReleaseHolder();
                state.Abandon();
                throw;
            }
        }

        if (status != 0)
        {
            held?.ReleaseHolder();
            return Refused<FelixSubscription>(state, status, error);
        }

        return SubscribedAsync(state, held);
    }

    /// <summary>
    /// Sends every publish this client has accepted, then stops publishing through it. Completes once each has
    /// been written and, if it asked for one, acknowledged.
    /// </summary>
    /// <remarks>
    /// Call it before disposing the client after <see cref="AckMode.None"/> publishes, which complete once
    /// queued: disposing drops whatever is still in the queue. Such a publish gets no answer from the broker,
    /// so this says the records were sent, not that they were accepted.
    /// Later publishes through this client fail, those of a producer made from it included; everything else
    /// keeps working. A client made with <see cref="WithIdentityAsync(string, string, CancellationToken)"/> needs a flush of its own.
    /// Cancelling stops the wait, and queued records may then be lost.
    /// </remarks>
    public unsafe Task FlushAsync(CancellationToken cancellationToken = default) =>
        NativeCall.Start<bool>(handle, cancellationToken, (client, cancel, userData) =>
            NativeMethods.felix_client_flush(client, cancel, &Callbacks.OnDone, userData));

    /// <summary>
    /// Frees the client, cancelling its pending calls. Publishes made with <see cref="AckMode.None"/> and still
    /// queued are lost; call <see cref="FlushAsync"/> first to send them.
    /// </summary>
    public void Dispose()
    {
        Close();
        handle.Dispose();
    }

    /// <summary>
    /// As <see cref="Dispose"/>, off the calling thread: freeing the last handle on the
    /// client's runtime can wait a few seconds for pending calls to report.
    /// </summary>
    public ValueTask DisposeAsync()
    {
        Close();
        return new(Task.Run(handle.Dispose));
    }

    /// <summary>
    /// Drops the client's reference on the token source, once. Subscriptions, sharded groups,
    /// cache watches and producers made from it hold their own, and a provider mid-fetch is not
    /// cancelled while any of them could still need its token.
    /// </summary>
    private void Close()
    {
        if (Interlocked.Exchange(ref closed, 1) == 0)
        {
            tokens?.ReleaseHolder();
        }
    }

    private static async Task<FelixClient> ConnectedAsync(CallState<FelixClientHandle> state, TokenSource? tokens)
    {
        try
        {
            return new(await state.WaitAsync().ConfigureAwait(false), tokens);
        }
        catch
        {
            // No client will be handed out, so a provider still running has no one to serve.
            tokens?.Cancel();
            throw;
        }
    }

    private static async Task<FelixSubscription> SubscribedAsync(CallState<FelixSubscriptionHandle> state, TokenSource? held)
    {
        FelixSubscriptionHandle handle;
        try
        {
            handle = await state.WaitAsync().ConfigureAwait(false);
        }
        catch
        {
            held?.ReleaseHolder();
            throw;
        }

        handle.Adopt(held);
        return new(handle);
    }

    /// <summary>
    /// The call returned an error, so its callback never runs. The library's message
    /// is per thread, so the caller reads it right after the call.
    /// </summary>
    private static Task<T> Refused<T>(CallStateBase state, int status, string? message) =>
        NativeCall.Refused<T>(state, status, message);
}

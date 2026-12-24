using System.Runtime.InteropServices;

namespace Felix.Native;

/// <summary>One slot of <c>FelixRecordResult</c>.</summary>
[StructLayout(LayoutKind.Sequential)]
internal unsafe struct NativeRecordResult
{
    public int Status;
    public byte HasOffset;
    public ulong Offset;
    public byte* Message;
}

/// <summary><c>FelixConnectOptions</c>: <c>size</c> says which fields the caller knows.</summary>
[StructLayout(LayoutKind.Sequential)]
internal struct NativeConnectOptions
{
    public nuint Size;
    public byte Publishers;
    public byte Timestamps;
    public nint TokenFetch;
    public nint TokenUserData;
    public nint TokenRelease;
    public uint ReconnectAttempts;
    public ulong ReconnectDeadlineMs;
    public ulong ReconnectBackoffMs;
    public ulong ReconnectMaxBackoffMs;
    public nint ClientCertFile;
    public nint ClientKeyFile;
    public byte DisableRecordHeaders;
    public byte AckOnCommit;
    public byte NoPublishShardStreams;
    public int ClientSubQueuePolicy;
    public int PublishSharding;
    public uint ClientSubQueueCapacity;
    public uint BrokerSubQueueCapacity;
    public uint PublishConnPool;
    public uint PublishStreamsPerConn;
    public uint PublishQueueDepth;
    public uint PublishShardStreams;
    public uint CacheConnPool;
    public uint CacheStreamsPerConn;
    public uint EventConnPool;
    public uint ClusterConnPool;
    public uint ClusterStreamsPerConn;
    public uint EventRouterMaxPending;
    public ulong PublishInflightBytes;
    public ulong MaxFrameBytes;
    public ulong EventConnRecvWindow;
    public ulong EventStreamRecvWindow;
    public ulong EventSendWindow;
    public ulong CacheConnRecvWindow;
    public ulong CacheStreamRecvWindow;
    public ulong CacheSendWindow;
    public ulong ConnectTimeoutMs;
    public ulong FinishTimeoutMs;
}

/// <summary><c>FelixGroupRecord</c>, borrowed for the length of a callback.</summary>
[StructLayout(LayoutKind.Sequential)]
internal unsafe struct NativeGroupRecord
{
    public ulong Offset;
    public uint Attempts;
    public ulong SkippedBefore;
    public byte* Payload;
    public nuint PayloadLen;
    public byte* Publisher;
    public nuint PublisherLen;
    public byte HasTimestamp;
    public ulong TimestampMicros;
    public byte SkippedReason;
}

/// <summary><c>FelixShardedGroupRecord</c>.</summary>
[StructLayout(LayoutKind.Sequential)]
internal struct NativeShardedGroupRecord
{
    public uint Shard;
    public NativeGroupRecord Record;
}

/// <summary><c>FelixGroupInfo</c>.</summary>
[StructLayout(LayoutKind.Sequential)]
internal struct NativeGroupInfo
{
    public byte HasCommitted;
    public ulong Committed;
    public ulong Tail;
    public ulong InFlight;
    public ulong Owed;
    public ulong DeadLetters;
}

/// <summary><c>FelixGroupPosition</c>.</summary>
[StructLayout(LayoutKind.Sequential)]
internal struct NativeGroupPosition
{
    public ulong Offset;
    public byte Moved;
}

/// <summary><c>FelixWatchItem</c>, borrowed for the length of a callback.</summary>
[StructLayout(LayoutKind.Sequential)]
internal unsafe struct NativeWatchItem
{
    public int Kind;
    public byte HasShard;
    public uint Shard;
    public byte* Key;
    public nuint KeyLen;
    public byte HasValue;
    public byte* Value;
    public nuint ValueLen;
    public ulong Offset;
    public ulong ExpiresAtMillis;
    public byte HasResumeFrom;
    public ulong ResumeFrom;
    public ulong SkippedBefore;
    public byte SkippedReason;
}

/// <summary><c>FelixCommitOp</c>; the pointers are owned by <see cref="NativeCommitOps"/>.</summary>
[StructLayout(LayoutKind.Sequential)]
internal unsafe struct NativeCommitOp
{
    public int Kind;
    public byte* Stream;
    public byte* Key;
    public byte* Data;
    public nuint DataLen;
}

/// <summary><c>FelixTrimOutcome</c>, borrowed for the length of a callback.</summary>
[StructLayout(LayoutKind.Sequential)]
internal struct NativeTrimOutcome
{
    public byte Trimmed;
    public byte HasOffset;
    public ulong Offset;
    public ulong Oldest;
    public ulong Tail;
}

/// <summary><c>FelixCursorError</c>, borrowed until the next native call on the thread.</summary>
[StructLayout(LayoutKind.Sequential)]
internal unsafe struct NativeCursorError
{
    public uint Reason;
    public ulong Requested;
    public ulong Available;
    public byte HasTrimHeaders;
    public byte* TrimHeaders;
    public nuint TrimHeadersLen;
}

/// <summary><c>FelixBrokerError</c>, borrowed until the next native call on the thread.</summary>
[StructLayout(LayoutKind.Sequential)]
internal unsafe struct NativeBrokerError
{
    public byte* Code;
    public uint Retry;
    public byte HasRetryAfter;
    public ulong RetryAfterMs;
    public byte* Reason;
    public byte HasLimit;
    public ulong LimitBytes;
}

/// <summary><c>FelixStateValue</c>, borrowed for the length of a callback.</summary>
[StructLayout(LayoutKind.Sequential)]
internal unsafe struct NativeStateValue
{
    public byte HasValue;
    public byte* Value;
    public nuint ValueLen;
    public byte HasVersion;
    public ulong Version;
    public byte HasAsOf;
    public ulong AsOf;
}

/// <summary>The C ABI of <c>felix.h</c>. Callbacks are unmanaged function pointers.</summary>
internal static unsafe partial class NativeMethods
{
    private const string Lib = "felix";

    static NativeMethods() => NativeLoader.EnsureInstalled();

    [LibraryImport(Lib)]
    internal static partial nint felix_cancel_token_new();

    [LibraryImport(Lib)]
    internal static partial void felix_cancel_token_cancel(nint token);

    [LibraryImport(Lib)]
    internal static partial void felix_cancel_token_free(nint token);

    [LibraryImport(Lib)]
    internal static partial byte* felix_last_error_message();

    [LibraryImport(Lib)]
    internal static partial byte felix_last_cursor_error(NativeCursorError* result);

    [LibraryImport(Lib)]
    internal static partial byte felix_last_broker_error(NativeBrokerError* result);

    [LibraryImport(Lib)]
    internal static partial byte felix_last_lag_error(ulong* resumeFrom);

    [LibraryImport(Lib)]
    internal static partial byte felix_last_write_was_cancelled();

    [LibraryImport(Lib)]
    internal static partial int felix_client_flush(
        nint client,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, void> callback,
        nint userData);

    [LibraryImport(Lib)]
    internal static partial void felix_client_free(nint client);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_client_publish(
        nint client,
        string tenantId,
        string ns,
        string stream,
        byte* payload,
        nuint payloadLen,
        byte* key,
        nuint keyLen,
        int ack,
        int delivery,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, byte, ulong, void> callback,
        nint userData);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_client_publish_batch(
        nint client,
        string tenantId,
        string ns,
        string stream,
        byte* data,
        nuint* lens,
        nuint count,
        byte* key,
        nuint keyLen,
        int ack,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, NativeRecordResult*, nuint, void> callback,
        nint userData);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_client_subscribe(
        nint client,
        string tenantId,
        string ns,
        string stream,
        uint shard,
        int start,
        ulong startOffset,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, nint, void> callback,
        nint userData);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_client_subscribe_range(
        nint client,
        string tenantId,
        string ns,
        string stream,
        uint shard,
        int start,
        ulong startOffset,
        ulong end,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, nint, void> callback,
        nint userData);

    [LibraryImport(Lib)]
    internal static partial int felix_subscription_next(
        nint subscription,
        long timeoutMs,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, nint, void> callback,
        nint userData);

    [LibraryImport(Lib)]
    internal static partial int felix_subscription_close_reason(nint subscription, int* outReason);

    [LibraryImport(Lib)]
    internal static partial int felix_subscription_start_offset(nint subscription, ulong* outOffset, byte* outHas);

    [LibraryImport(Lib)]
    internal static partial void felix_subscription_free(nint subscription);

    [LibraryImport(Lib)]
    internal static partial int felix_event_payload(nint ev, byte** outData, nuint* outLen);

    [LibraryImport(Lib)]
    internal static partial int felix_event_offset(nint ev, ulong* outOffset, byte* outHas);

    [LibraryImport(Lib)]
    internal static partial int felix_event_skipped_before(nint ev, ulong* outSkipped);

    [LibraryImport(Lib)]
    internal static partial int felix_event_skip_reason(nint ev, byte* outReason);

    [LibraryImport(Lib)]
    internal static partial void felix_event_free(nint ev);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_client_connect_with(
        string addrs,
        string tenantId,
        string? token,
        string? serverName,
        string? caFile,
        NativeConnectOptions* options,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, nint, void> callback,
        nint userData);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_token_reply_ok(nint reply, string? token);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_token_reply_err(nint reply, string? message);

    [LibraryImport(Lib)]
    internal static partial int felix_event_publisher(nint ev, byte** outData, nuint* outLen);

    [LibraryImport(Lib)]
    internal static partial int felix_event_timestamp(nint ev, ulong* outMicros, byte* outHas);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_client_group_poll(
        nint client,
        string tenantId,
        string ns,
        string stream,
        uint shard,
        string group,
        uint maxRecords,
        ulong waitMs,
        ulong visibilityMs,
        string? consumer,
        byte reclaim,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, NativeGroupRecord*, nuint, void> callback,
        nint userData);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_client_group_ack(
        nint client,
        string tenantId,
        string ns,
        string stream,
        uint shard,
        string group,
        ulong offset,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, void> callback,
        nint userData);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_client_group_nack(
        nint client,
        string tenantId,
        string ns,
        string stream,
        uint shard,
        string group,
        ulong offset,
        uint attempts,
        ulong delayMs,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, void> callback,
        nint userData);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_client_group_dead_letter(
        nint client,
        string tenantId,
        string ns,
        string stream,
        uint shard,
        string group,
        ulong offset,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, void> callback,
        nint userData);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_client_group_discard(
        nint client,
        string tenantId,
        string ns,
        string stream,
        uint shard,
        string group,
        ulong offset,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, void> callback,
        nint userData);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_client_group_redrive(
        nint client,
        string tenantId,
        string ns,
        string stream,
        uint shard,
        string group,
        ulong offset,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, void> callback,
        nint userData);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_client_group_extend(
        nint client,
        string tenantId,
        string ns,
        string stream,
        uint shard,
        string group,
        ulong offset,
        uint attempts,
        ulong extendMs,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, ulong, void> callback,
        nint userData);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_client_group_dead_letters(
        nint client,
        string tenantId,
        string ns,
        string stream,
        uint shard,
        string group,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, ulong*, nuint, void> callback,
        nint userData);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_client_group_seek(
        nint client,
        string tenantId,
        string ns,
        string stream,
        uint shard,
        string group,
        int start,
        ulong startOffset,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, ulong, byte, void> callback,
        nint userData);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_client_group_create(
        nint client,
        string tenantId,
        string ns,
        string stream,
        uint shard,
        string group,
        int start,
        ulong startOffset,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, ulong, byte, void> callback,
        nint userData);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_client_group_describe(
        nint client,
        string tenantId,
        string ns,
        string stream,
        uint shard,
        string group,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, NativeGroupInfo*, void> callback,
        nint userData);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_client_group_delete(
        nint client,
        string tenantId,
        string ns,
        string stream,
        uint shard,
        string group,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, byte, void> callback,
        nint userData);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_client_stream_shards(
        nint client,
        string tenantId,
        string ns,
        string stream,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, uint, void> callback,
        nint userData);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_client_group_sharded(
        nint client,
        string tenantId,
        string ns,
        string stream,
        string group,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, nint, void> callback,
        nint userData);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_client_group_create_stream(
        nint client,
        string tenantId,
        string ns,
        string stream,
        string group,
        int start,
        ulong startOffset,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, NativeGroupPosition*, nuint, void> callback,
        nint userData);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_client_group_seek_stream(
        nint client,
        string tenantId,
        string ns,
        string stream,
        string group,
        int start,
        ulong startOffset,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, NativeGroupPosition*, nuint, void> callback,
        nint userData);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_client_group_describe_stream(
        nint client,
        string tenantId,
        string ns,
        string stream,
        string group,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, NativeGroupInfo*, nuint, void> callback,
        nint userData);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_client_group_delete_stream(
        nint client,
        string tenantId,
        string ns,
        string stream,
        string group,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, byte, void> callback,
        nint userData);

    [LibraryImport(Lib)]
    internal static partial int felix_sharded_group_shards(nint group, uint* outShards);

    [LibraryImport(Lib)]
    internal static partial int felix_sharded_group_poll(
        nint group,
        uint maxRecords,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, NativeShardedGroupRecord*, nuint, void> callback,
        nint userData);

    [LibraryImport(Lib)]
    internal static partial void felix_sharded_group_free(nint group);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_client_cache_put(
        nint client,
        string tenantId,
        string ns,
        string cache,
        string key,
        byte* value,
        nuint len,
        ulong ttlMs,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, void> callback,
        nint userData);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_client_cache_get(
        nint client,
        string tenantId,
        string ns,
        string cache,
        string key,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, byte, byte*, nuint, void> callback,
        nint userData);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_client_cache_delete(
        nint client,
        string tenantId,
        string ns,
        string cache,
        string key,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, byte, byte*, nuint, void> callback,
        nint userData);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_client_cache_get_versioned(
        nint client,
        string tenantId,
        string ns,
        string cache,
        string key,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, byte, byte*, nuint, ulong, void> callback,
        nint userData);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_client_cache_put_if(
        nint client,
        string tenantId,
        string ns,
        string cache,
        string key,
        byte* value,
        nuint len,
        ulong ttlMs,
        int kind,
        ulong version,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, byte, byte, ulong, void> callback,
        nint userData);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_client_cache_delete_if(
        nint client,
        string tenantId,
        string ns,
        string cache,
        string key,
        ulong version,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, byte, byte, ulong, void> callback,
        nint userData);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_client_counter_add(
        nint client,
        string tenantId,
        string ns,
        string cache,
        string key,
        long delta,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, byte, long, void> callback,
        nint userData);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_client_counter_get(
        nint client,
        string tenantId,
        string ns,
        string cache,
        string key,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, byte, long, void> callback,
        nint userData);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_client_watch_cache(
        nint client,
        string tenantId,
        string ns,
        string cache,
        int kind,
        string filter,
        byte retained,
        byte hasFromOffset,
        ulong fromOffset,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, nint, void> callback,
        nint userData);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_client_watch_cache_sharded(
        nint client,
        string tenantId,
        string ns,
        string cache,
        string prefix,
        byte retained,
        uint* shards,
        ulong* offsets,
        nuint count,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, nint, void> callback,
        nint userData);

    [LibraryImport(Lib)]
    internal static partial int felix_cache_watch_next(
        nint watch,
        long timeoutMs,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, NativeWatchItem*, void> callback,
        nint userData);

    [LibraryImport(Lib)]
    internal static partial int felix_cache_watch_retained_count(nint watch, ulong* count, byte* has);

    [LibraryImport(Lib)]
    internal static partial int felix_cache_watch_reconnects(nint watch, ulong* reconnects);

    [LibraryImport(Lib)]
    internal static partial int felix_cache_watch_resume_offsets(nint watch, uint* shards, ulong* offsets, nuint cap, nuint* count);

    [LibraryImport(Lib)]
    internal static partial void felix_cache_watch_free(nint watch);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_client_commit(
        nint client,
        string tenantId,
        string ns,
        byte* entityKey,
        nuint entityKeyLen,
        NativeCommitOp* ops,
        nuint count,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, ulong, void> callback,
        nint userData);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_client_commit_on_shard(
        nint client,
        string tenantId,
        string ns,
        uint shard,
        byte* entityKey,
        nuint entityKeyLen,
        NativeCommitOp* ops,
        nuint count,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, ulong, void> callback,
        nint userData);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_client_commit_if(
        nint client,
        string tenantId,
        string ns,
        byte* entityKey,
        nuint entityKeyLen,
        NativeCommitOp* ops,
        nuint count,
        ulong expectedOffset,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, byte, ulong, void> callback,
        nint userData);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_client_commit_if_on_shard(
        nint client,
        string tenantId,
        string ns,
        uint shard,
        byte* entityKey,
        nuint entityKeyLen,
        NativeCommitOp* ops,
        nuint count,
        ulong expectedOffset,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, byte, ulong, void> callback,
        nint userData);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_client_publish_if(
        nint client,
        string tenantId,
        string ns,
        string stream,
        byte* key,
        nuint keyLen,
        byte* data,
        nuint* lens,
        nuint count,
        ulong expectedOffset,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, byte, ulong, void> callback,
        nint userData);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_client_publish_if_on_shard(
        nint client,
        string tenantId,
        string ns,
        string stream,
        uint shard,
        byte* data,
        nuint* lens,
        nuint count,
        ulong expectedOffset,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, byte, ulong, void> callback,
        nint userData);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_client_trim_before(
        nint client,
        string tenantId,
        string ns,
        string stream,
        uint shard,
        ulong before,
        ulong expectedOffset,
        byte* headers,
        nuint headersLen,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, NativeTrimOutcome*, void> callback,
        nint userData);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_client_state_get(
        nint client,
        string tenantId,
        string ns,
        string stream,
        byte* entityKey,
        nuint entityKeyLen,
        string key,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, NativeStateValue*, void> callback,
        nint userData);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_client_state_get_on_shard(
        nint client,
        string tenantId,
        string ns,
        string stream,
        uint shard,
        string key,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, NativeStateValue*, void> callback,
        nint userData);

    [LibraryImport(Lib)]
    internal static partial int felix_client_idempotent_producer(
        nint client,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, nint, void> callback,
        nint userData);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_producer_publish(
        nint producer,
        string tenantId,
        string ns,
        string stream,
        byte* data,
        nuint* lens,
        nuint count,
        byte* key,
        nuint keyLen,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, byte, ulong, void> callback,
        nint userData);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_producer_publish_batches(
        nint producer,
        string tenantId,
        string ns,
        string stream,
        byte* data,
        nuint* lens,
        nuint count,
        nuint* batchSizes,
        nuint batchCount,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, void> callback,
        nint userData);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_producer_abandon_in_doubt(
        nint producer,
        string tenantId,
        string ns,
        string stream,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, void> callback,
        nint userData);

    [LibraryImport(Lib)]
    internal static partial int felix_producer_id(nint producer, ulong* id);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_producer_id_for(nint producer, string tenantId, string ns, string stream, ulong* id);

    [LibraryImport(Lib)]
    internal static partial int felix_producer_close(
        nint producer,
        long timeoutMs,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, void> callback,
        nint userData);

    [LibraryImport(Lib)]
    internal static partial void felix_producer_free(nint producer);

    [LibraryImport(Lib)]
    internal static partial int felix_client_endpoints(
        nint client,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, byte**, nuint, void> callback,
        nint userData);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_client_publish_on_shard(
        nint client,
        string tenantId,
        string ns,
        string stream,
        uint shard,
        byte* data,
        nuint* lens,
        nuint count,
        int ack,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, NativeRecordResult*, nuint, void> callback,
        nint userData);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_client_publish_records(
        nint client,
        string tenantId,
        string ns,
        string stream,
        byte* data,
        nuint* lens,
        byte* keys,
        nuint* keyLens,
        nuint count,
        int ack,
        int delivery,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, NativeRecordResult*, nuint, void> callback,
        nint userData);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_client_offset_for_time(
        nint client,
        string tenantId,
        string ns,
        string stream,
        uint shard,
        ulong atMicros,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, byte, ulong, void> callback,
        nint userData);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_client_subscribe_sharded(
        nint client,
        string tenantId,
        string ns,
        string stream,
        int start,
        ulong startOffset,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, nint, void> callback,
        nint userData);

    [LibraryImport(Lib, StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int felix_client_resubscribe_sharded(
        nint client,
        string tenantId,
        string ns,
        string stream,
        uint* shards,
        ulong* offsets,
        nuint count,
        int start,
        ulong startOffset,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, nint, void> callback,
        nint userData);

    [LibraryImport(Lib)]
    internal static partial int felix_sharded_next(
        nint subscription,
        long timeoutMs,
        nint cancel,
        delegate* unmanaged[Cdecl]<nint, int, byte*, int, uint, nint, void> callback,
        nint userData);

    [LibraryImport(Lib)]
    internal static partial int felix_sharded_shards(nint subscription, uint* outShards);

    [LibraryImport(Lib)]
    internal static partial int felix_sharded_positions(nint subscription, uint* shards, ulong* offsets, nuint cap, nuint* outCount);

    [LibraryImport(Lib)]
    internal static partial void felix_sharded_subscription_free(nint subscription);

    /// <summary>The library's message for the last failed call on this thread, copied.</summary>
    internal static string? LastError()
    {
        var ptr = felix_last_error_message();
        return ptr is null ? null : Marshal.PtrToStringUTF8((nint)ptr);
    }

    /// <summary>
    /// Why the last call on this thread was refused with <see cref="FelixStatus.Cursor"/>, copied, or
    /// null when there is nothing to read. Only meaningful where the status is seen: inside the
    /// callback that received it, or right after a call that returned it.
    /// </summary>
    internal static CursorDetails? LastCursor()
    {
        NativeCursorError native;
        if (felix_last_cursor_error(&native) == 0)
        {
            return null;
        }

        // Absent (a floor retention set) is null, which is not the same as an empty header.
        ReadOnlyMemory<byte>? headers = null;
        if (native.HasTrimHeaders != 0)
        {
            headers = new ReadOnlySpan<byte>(native.TrimHeaders, checked((int)native.TrimHeadersLen)).ToArray();
        }

        // Unchecked, as every offset here is: an offset past long.MaxValue must not turn the
        // refusal into an OverflowException.
        return new CursorDetails(
            native.Reason == 0 ? CursorReason.TooOld : CursorReason.InFuture,
            unchecked((long)native.Requested),
            unchecked((long)native.Available),
            headers);
    }

    /// <summary>
    /// The broker's refusal behind the last failure on this thread. Null as well when the native library is
    /// not loadable, so a status can be turned into an exception without it.
    /// </summary>
    internal static BrokerErrorDetails? LastBroker()
    {
        NativeBrokerError native;
        try
        {
            if (felix_last_broker_error(&native) == 0)
            {
                return null;
            }
        }
        catch (DllNotFoundException)
        {
            return null;
        }

        return Details(native);
    }

    /// <summary>A copy of <paramref name="native"/> that outlives the next native call.</summary>
    internal static BrokerErrorDetails Details(in NativeBrokerError native) => new(
        Utf8(native.Code) ?? string.Empty,
        (RetryClass)native.Retry,
        // Capped, since a TimeSpan holds less than the wire's 64 bits of milliseconds.
        native.HasRetryAfter != 0 ? TimeSpan.FromMilliseconds(Math.Min(native.RetryAfterMs, int.MaxValue)) : null,
        Utf8(native.Reason),
        native.HasLimit != 0 ? unchecked((long)native.LimitBytes) : null);

    /// <summary>The first dropped offset, when the last failure on this thread was a lag.</summary>
    internal static long? LastLag()
    {
        ulong resumeFrom;
        return felix_last_lag_error(&resumeFrom) != 0 ? unchecked((long)resumeFrom) : null;
    }

    /// <summary>
    /// Whether the last failure on this thread was a cancel that came too late to stop the write. False as well
    /// when the native library is not loadable, as for <see cref="LastBroker"/>.
    /// </summary>
    internal static bool LastWriteWasCancelled()
    {
        try
        {
            return felix_last_write_was_cancelled() != 0;
        }
        catch (DllNotFoundException)
        {
            return false;
        }
    }

    internal static string? Utf8(byte* ptr) => ptr is null ? null : Marshal.PtrToStringUTF8((nint)ptr);
}

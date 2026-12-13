using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;

namespace Felix.Native;

/// <summary>
/// The native callbacks. Each runs on a library thread, copies every borrowed
/// buffer before returning, and never lets an exception escape: an unwinding
/// exception would end the process, so a failure faults the call's task instead.
/// </summary>
internal static unsafe partial class Callbacks
{
    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    internal static void OnConnect(nint userData, int status, byte* message, nint client)
    {
        var state = CallState<FelixClientHandle>.Take(userData);
        if (state is null)
        {
            Lost();
            return;
        }

        try
        {
            if (status == 0 && state.Token.IsCancellationRequested)
            {
                // The call finished as the caller cancelled: hand out nothing.
                TryFree(() => NativeMethods.felix_client_free(client));
                state.Fail(new OperationCanceledException(state.Token));
            }
            else if (status == 0)
            {
                state.Succeed(new FelixClientHandle(client));
            }
            else
            {
                state.Fail(status, NativeMethods.Utf8(message));
            }
        }
        catch (Exception e)
        {
            if (status == 0)
            {
                TryFree(() => NativeMethods.felix_client_free(client));
            }

            CallState<FelixClientHandle>.TryFail(state, e);
        }
    }

    /// <summary>The library wants a token: starts the provider and returns at once.</summary>
    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    internal static void OnTokenFetch(nint userData, nint reply)
    {
        try
        {
            TokenSource.FromHandle(userData)!.Fetch(reply);
        }
        catch
        {
            // The reply must still be answered, or the library waits on it for good.
            TryFree(() => NativeMethods.felix_token_reply_err(reply, "the token provider could not be started"));
        }
    }

    /// <summary>The library is done with the source: after the client is freed and every reply answered.</summary>
    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    internal static void OnTokenRelease(nint userData)
    {
        try
        {
            TokenSource.FromHandle(userData)?.Release();
        }
        catch
        {
            // A callback must not throw.
        }
    }

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    internal static void OnPublish(nint userData, int status, byte* message, byte hasOffset, ulong offset)
    {
        var state = CallState<long?>.Take(userData);
        if (state is null)
        {
            Lost();
            return;
        }

        try
        {
            if (status == 0)
            {
                state.Succeed(hasOffset != 0 ? unchecked((long)offset) : null);
            }
            else
            {
                state.Fail(status, NativeMethods.Utf8(message));
            }
        }
        catch (Exception e)
        {
            CallState<long?>.TryFail(state, e);
        }
    }

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    internal static void OnBatch(nint userData, int status, byte* message, NativeRecordResult* results, nuint count)
    {
        var state = CallState<long?[]>.Take(userData);
        if (state is null)
        {
            Lost();
            return;
        }

        try
        {
            if (status != 0)
            {
                state.Fail(status, NativeMethods.Utf8(message));
                return;
            }

            var offsets = new long?[(int)count];
            for (var i = 0; i < offsets.Length; i++)
            {
                var record = results[i];
                if (record.Status != 0)
                {
                    state.Fail(record.Status, NativeMethods.Utf8(record.Message));
                    return;
                }

                offsets[i] = record.HasOffset != 0 ? unchecked((long)record.Offset) : null;
            }

            state.Succeed(offsets);
        }
        catch (Exception e)
        {
            CallState<long?[]>.TryFail(state, e);
        }
    }

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    internal static void OnSubscribe(nint userData, int status, byte* message, nint subscription)
    {
        var state = CallState<FelixSubscriptionHandle>.Take(userData);
        if (state is null)
        {
            Lost();
            return;
        }

        try
        {
            if (status == 0 && state.Token.IsCancellationRequested)
            {
                // The call finished as the caller cancelled: hand out nothing.
                TryFree(() => NativeMethods.felix_subscription_free(subscription));
                state.Fail(new OperationCanceledException(state.Token));
            }
            else if (status == 0)
            {
                state.Succeed(new FelixSubscriptionHandle(subscription));
            }
            else
            {
                state.Fail(status, NativeMethods.Utf8(message));
            }
        }
        catch (Exception e)
        {
            if (status == 0)
            {
                TryFree(() => NativeMethods.felix_subscription_free(subscription));
            }

            CallState<FelixSubscriptionHandle>.TryFail(state, e);
        }
    }

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    internal static void OnEvent(nint userData, int status, byte* message, nint ev)
    {
        var state = CallState<FelixEvent?>.Take(userData);
        if (state is null)
        {
            Lost();
            return;
        }

        try
        {
            if (status == 0)
            {
                state.Succeed(CopyEvent(ev));
            }
            else if (status == (int)FelixStatus.Timeout)
            {
                state.Succeed(null);
            }
            else
            {
                state.Fail(status, NativeMethods.Utf8(message));
            }
        }
        catch (Exception e)
        {
            CallState<FelixEvent?>.TryFail(state, e);
        }
    }

    /// <summary>
    /// A callback with no pending call means the handle table is corrupt: completing some
    /// other call, or none, would hang or misreport. Ending the process is the honest option.
    /// </summary>
    internal static void Lost() =>
        Environment.FailFast("felix: a native callback arrived for a call that is no longer pending; the SDK's call table is corrupt");

    internal static void TryFree(Action free)
    {
        try
        {
            free();
        }
        catch
        {
            // A callback must not throw.
        }
    }

    /// <summary>Copies the event out of native memory and frees it.</summary>
    private static FelixEvent CopyEvent(nint ev)
    {
        using var handle = new FelixEventHandle(ev);
        byte* data;
        nuint length;
        Check(NativeMethods.felix_event_payload(ev, &data, &length));
        var payload = length == 0 ? Array.Empty<byte>() : new ReadOnlySpan<byte>(data, checked((int)length)).ToArray();

        ulong offset;
        byte hasOffset;
        Check(NativeMethods.felix_event_offset(ev, &offset, &hasOffset));

        ulong skipped;
        Check(NativeMethods.felix_event_skipped_before(ev, &skipped));
        byte reason;
        Check(NativeMethods.felix_event_skip_reason(ev, &reason));

        byte* who;
        nuint whoLength;
        Check(NativeMethods.felix_event_publisher(ev, &who, &whoLength));
        var publisher = who is null || whoLength == 0 ? null : Encoding.UTF8.GetString(who, checked((int)whoLength));

        ulong micros;
        byte hasMicros;
        Check(NativeMethods.felix_event_timestamp(ev, &micros, &hasMicros));

        byte* keyData;
        nuint keyLength;
        Check(NativeMethods.felix_event_key(ev, &keyData, &keyLength));
        // An if, not `cond ? null : bytes`: that has type byte[], and a null byte[] converts to an
        // empty (non-null) ReadOnlyMemory<byte>?, which would turn "no key" into "empty key".
        ReadOnlyMemory<byte>? key = null;
        if (keyData is not null && keyLength != 0)
        {
            key = CopyBytes(keyData, keyLength);
        }

        nuint headerCount;
        Check(NativeMethods.felix_event_header_count(ev, &headerCount));
        var headers = new Header[checked((int)headerCount)];
        for (var i = 0; i < headers.Length; i++)
        {
            byte* name;
            nuint nameLength;
            byte* value;
            nuint valueLength;
            Check(NativeMethods.felix_event_header(ev, (nuint)i, &name, &nameLength, &value, &valueLength));
            headers[i] = new Header(Encoding.UTF8.GetString(name, checked((int)nameLength)), CopyBytes(value, valueLength));
        }

        return new FelixEvent(
            payload,
            hasOffset != 0 ? unchecked((long)offset) : null,
            unchecked((long)skipped),
            publisher,
            hasMicros != 0 ? unchecked((long)micros) : null,
            key,
            headers,
            (SkipReason)reason);
    }

    internal static void Check(int status)
    {
        if (status != 0)
        {
            throw FelixException.FromStatus(status, NativeMethods.LastError());
        }
    }
}

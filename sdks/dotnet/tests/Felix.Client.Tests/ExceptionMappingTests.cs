using Xunit;

namespace Felix.Client.Tests;

public class ExceptionMappingTests
{
    [Theory]
    [InlineData(FelixStatus.Connection, true)]
    [InlineData(FelixStatus.ShardUnavailable, true)]
    [InlineData(FelixStatus.Overloaded, true)]
    [InlineData(FelixStatus.Auth, false)]
    [InlineData(FelixStatus.NotFound, false)]
    [InlineData(FelixStatus.OutcomeUnknown, false)]
    [InlineData(FelixStatus.InvalidArgument, false)]
    [InlineData(FelixStatus.Dropped, false)]
    public void RetryClassMatchesTheCAbi(FelixStatus status, bool retryable)
    {
        var error = Assert.IsType<FelixException>(FelixException.FromStatus((int)status, "m"));
        Assert.Equal(status, error.Status);
        Assert.Equal(retryable, error.IsRetryable);
    }

    [Fact]
    public void OutcomeUnknownIsFlagged()
    {
        var error = Assert.IsType<FelixException>(FelixException.FromStatus(27, "may have landed"));
        Assert.True(error.OutcomeUnknown);
        Assert.False(error.IsRetryable);
        Assert.Equal("may have landed", error.Message);
    }

    [Fact]
    public void CancelledBecomesOperationCanceled()
    {
        using var source = new CancellationTokenSource();
        var error = Assert.IsAssignableFrom<OperationCanceledException>(FelixException.FromStatus(3, null, source.Token));
        Assert.Equal(source.Token, error.CancellationToken);
    }

    [Theory]
    [InlineData("limit_exceeded", "storage_quota")]
    [InlineData("limit_exceeded", "namespace_storage_quota")]
    [InlineData("overloaded", "disk_low")]
    public unsafe void AStorageRefusalKeepsItsReasonAndWait(string code, string reason)
    {
        fixed (byte* codeUtf8 = System.Text.Encoding.UTF8.GetBytes(code + "\0"))
        fixed (byte* reasonUtf8 = System.Text.Encoding.UTF8.GetBytes(reason + "\0"))
        {
            var native = new Native.NativeBrokerError
            {
                Code = codeUtf8,
                Retry = (uint)RetryClass.RetryAfter,
                HasRetryAfter = 1,
                RetryAfterMs = 30_000,
                Reason = reasonUtf8,
            };
            Assert.Equal(
                new BrokerErrorDetails(code, RetryClass.RetryAfter, TimeSpan.FromSeconds(30), reason, null),
                Native.NativeMethods.Details(native));
        }
    }

    [Fact]
    public void AMissingMessageStillSaysWhat()
    {
        var error = Assert.IsType<FelixException>(FelixException.FromStatus(21, null));
        Assert.Contains("Connection", error.Message);
    }
}

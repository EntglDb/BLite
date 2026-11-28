using System.Runtime.CompilerServices;
using BLite.Core.Storage;

namespace BLite.Tests;

/// <summary>
/// What the suite does so that a loaded CI runner does not fail tests about something else.
/// <para>
/// <see cref="LockTimeout.Default"/> gives a writer 500 ms to take the file-wide write lock or the
/// commit lock. On a loaded runner (xunit runs test classes in parallel on a few cores, and other
/// classes block threads) a writer regularly waits longer than that for a commit that is itself
/// waiting for the disk, and the test fails with a <see cref="TimeoutException"/> that says
/// nothing about what it checks. The module initializer replaces the default for every engine
/// the suite opens with <see cref="LockTimeout"/>, which no loaded runner reaches: a timeout can
/// only mean a real deadlock. Tests whose subject is a timeout set their own values explicitly.
/// </para>
/// </summary>
internal static class LoadTolerant
{
    /// <summary>Lock timeouts a loaded runner does not reach; only a deadlock does.</summary>
    public static readonly LockTimeout LockTimeout = LockTimeout.From(readTimeoutMs: 30_000, writeTimeoutMs: 30_000);

    /// <summary>
    /// The 500 ms the library ships with, for tests that make a lock wait time out on purpose and
    /// would otherwise wait the full <see cref="LockTimeout"/>.
    /// </summary>
    public static readonly LockTimeout ShortLockTimeout = LockTimeout.From(readTimeoutMs: 500, writeTimeoutMs: 500);

    [ModuleInitializer]
    internal static void UseLoadTolerantDefault() => LockTimeout.DefaultOverride = LockTimeout;

    /// <summary>
    /// Polls <paramref name="condition"/> until it holds, instead of sleeping a fixed time and
    /// hoping the background work is done by then. Fails with <paramref name="what"/> after
    /// <paramref name="timeoutMs"/>.
    /// </summary>
    public static async Task WaitUntilAsync(Func<bool> condition, string what, int timeoutMs = 10_000)
    {
        var deadline = Environment.TickCount64 + timeoutMs;
        while (!condition())
        {
            if (Environment.TickCount64 >= deadline)
                Assert.Fail($"Timed out after {timeoutMs} ms waiting until {what}");
            await Task.Delay(5);
        }
    }
}

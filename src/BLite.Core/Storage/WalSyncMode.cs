namespace BLite.Core.Storage;

/// <summary>
/// When the write-ahead log is synced to disk (<see cref="PageFileConfig.WalSync"/>): the trade-off
/// between commit latency and what an acknowledged commit survives.
/// <para>
/// In both modes a commit is handed to the OS before it is acknowledged, so a crash of the process
/// alone loses no acknowledged commit. In both modes the WAL is synced before a freed page is
/// written to the data file, before a checkpoint copies pages to the data file, and when it is
/// truncated, so a power loss or OS crash cannot keep a free and lose the commit that made it:
/// documents never come back pointing at freed pages (#260).
/// </para>
/// </summary>
public enum WalSyncMode
{
    /// <summary>
    /// The default. A commit is acknowledged once its WAL records are handed to the OS, without
    /// waiting for the disk, so commit latency stays low.
    /// <para>
    /// Survives a process crash with every acknowledged commit. A power loss or OS crash can lose
    /// the most recent acknowledged commits (those not yet synced by a later free, checkpoint or
    /// clean close) and comes back in the state of an earlier commit. Like SQLite's
    /// <c>synchronous=NORMAL</c> in WAL mode.
    /// </para>
    /// </summary>
    Normal = 0,

    /// <summary>
    /// Every commit (once per group-commit batch) syncs the WAL to disk (<c>fsync</c>,
    /// <c>F_FULLFSYNC</c> on macOS, <c>FlushFileBuffers</c> on Windows) before it is acknowledged.
    /// <para>
    /// Survives a process crash and a power loss or OS crash with every acknowledged commit. Each
    /// commit waits for the disk, which can cost from a fraction of a millisecond to tens of
    /// milliseconds per commit depending on the storage. Like SQLite's <c>synchronous=FULL</c>.
    /// </para>
    /// </summary>
    EveryCommit = 1,
}

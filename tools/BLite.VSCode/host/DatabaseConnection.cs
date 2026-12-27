using System.Buffers.Binary;
using System.Security.Cryptography;
using BLite.Core;
using BLite.Core.Encryption;
using BLite.Core.Storage;

namespace BLite.VSCode.Host;

/// <summary>
/// A database the user has added to the explorer.
/// <para>
/// By default an engine locks its files, so keeping one open would stop the user's own
/// application from starting. The engine is therefore open only while operations run and for
/// <see cref="IdleTime"/> after them; opening takes a few milliseconds.
/// </para>
/// <para>
/// A read-only connection works on a <see cref="DatabaseSnapshot"/> instead, which locks nothing,
/// so its engine stays open.
/// </para>
/// </summary>
public sealed class DatabaseConnection : IAsyncDisposable
{
    // "BLCE", as AesGcmCryptoProvider writes it (little-endian) at the start of encrypted files.
    private const uint EncryptedMagic = 0x424C4345;

    // Where that header tells how the key is made, and the value for a key given as such.
    private const int KeyDerivationOffset = 6;
    private const byte MasterKeyDerivation = 2;

    // By default a write gives up after half a second, which one sync of a busy disk can take.
    // Here, waiting is better than failing halfway through a change to many documents.
    private static readonly LockTimeout s_lockTimeout = LockTimeout.From(30_000, 30_000);

    private static readonly TimeSpan s_busyRetryDelay = TimeSpan.FromMilliseconds(100);

    private readonly SemaphoreSlim _gate = new(1, 1);
    private readonly Timer _idleTimer;
    // The passphrase or, for a database that has one, the master key as text.
    private readonly string? _passphrase;
    private readonly DatabaseSnapshot? _snapshot;
    private BLiteEngine? _engine;
    private bool _disposed;

    private DatabaseConnection(string path, string? passphrase, DatabaseSnapshot? snapshot)
    {
        Path = path;
        _passphrase = passphrase;
        _snapshot = snapshot;
        _idleTimer = new Timer(_ => _ = ReleaseIdleAsync());
    }

    /// <summary>How long the engine stays open after an operation, for the ones that follow it.</summary>
    public static TimeSpan IdleTime { get; set; } = TimeSpan.FromMilliseconds(300);

    /// <summary>How long to wait for another process to close the database before reporting it busy.</summary>
    public static TimeSpan BusyTimeout { get; set; } = TimeSpan.FromSeconds(1);

    public string Path { get; }

    public bool IsReadOnly => _snapshot != null;

    public bool IsEncrypted { get; private set; }

    /// <summary>Connects to an existing database, opening it once to check that it can be read.</summary>
    public static async Task<DatabaseConnection> OpenAsync(string path, string? passphrase, bool readOnly, CancellationToken ct)
    {
        var snapshot = readOnly ? await WaitWhileBusyAsync(() => DatabaseSnapshot.Create(path), ct) : null;
        var connection = new DatabaseConnection(path, passphrase, snapshot);
        try
        {
            await connection.UseAsync((_, _) => Task.FromResult(0), ct);
            return connection;
        }
        catch
        {
            await connection.DisposeAsync();
            throw;
        }
    }

    /// <summary>Creates an empty database at <paramref name="path"/>, where nothing may exist yet.</summary>
    public static void Create(string path, string? passphrase)
    {
        if (File.Exists(path))
            throw new HostException(HostException.Invalid, $"The file '{path}' already exists.");
        // A write-ahead log left there by a deleted database would be replayed into the new one.
        if (File.Exists(System.IO.Path.ChangeExtension(path, ".wal")))
            throw new HostException(HostException.Invalid,
                $"'{System.IO.Path.GetFileName(System.IO.Path.ChangeExtension(path, ".wal"))}' of another database is in the same folder. Choose another name.");

        using var engine = string.IsNullOrEmpty(passphrase)
            ? new BLiteEngine(path, PageFileConfig.Default with { LockTimeout = s_lockTimeout })
            : new BLiteEngine(path, new CryptoOptions(passphrase), baseConfig: new PageFileConfig { LockTimeout = s_lockTimeout });
    }

    /// <summary>
    /// Runs an operation on the open engine, one at a time. A failed one may leave the engine's
    /// memory out of step with the files (a half-built index, for one), so the engine is closed.
    /// </summary>
    public async Task<T> UseAsync<T>(Func<BLiteEngine, CancellationToken, Task<T>> operation, CancellationToken ct)
    {
        await _gate.WaitAsync(ct);
        try
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            _idleTimer.Change(Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
            _engine ??= await WaitWhileBusyAsync(OpenEngineOrReportBusy, ct);
            return await operation(_engine, ct);
        }
        catch
        {
            CloseEngine();
            throw;
        }
        finally
        {
            if (_engine != null && _snapshot == null)
                _idleTimer.Change(IdleTime, Timeout.InfiniteTimeSpan);
            _gate.Release();
        }
    }

    public async ValueTask DisposeAsync()
    {
        await _gate.WaitAsync();
        try
        {
            if (_disposed) return;
            _disposed = true;
            await _idleTimer.DisposeAsync();
            CloseEngine();
            _snapshot?.Dispose();
        }
        finally
        {
            _gate.Release();
        }
    }

    private async Task ReleaseIdleAsync()
    {
        // If an operation is running, it restarts the timer when it ends.
        if (!await _gate.WaitAsync(0)) return;
        try
        {
            CloseEngine();
        }
        finally
        {
            _gate.Release();
        }
    }

    private void CloseEngine()
    {
        _engine?.Dispose();
        _engine = null;
    }

    /// <summary>Closes the files after the running operation, if any. The next one opens them again.</summary>
    public async Task ReleaseAsync()
    {
        if (_snapshot != null) return;
        await _gate.WaitAsync();
        try
        {
            CloseEngine();
        }
        finally
        {
            _gate.Release();
        }
    }

    private static async Task<T> WaitWhileBusyAsync<T>(Func<T> open, CancellationToken ct)
    {
        var deadline = DateTime.UtcNow + BusyTimeout;
        while (true)
        {
            try
            {
                return open();
            }
            catch (HostException ex) when (ex.Code == HostException.Busy && DateTime.UtcNow < deadline)
            {
                await Task.Delay(s_busyRetryDelay, ct);
            }
        }
    }

    private BLiteEngine OpenEngineOrReportBusy()
    {
        try
        {
            return OpenEngine();
        }
        // Only the base type: a missing file or directory has a type of its own.
        catch (IOException ex) when (ex.GetType() == typeof(IOException))
        {
            throw new HostException(HostException.Busy,
                $"'{System.IO.Path.GetFileName(Path)}' is in use by another process, which opened it for itself only.", ex);
        }
    }

    private BLiteEngine OpenEngine()
    {
        var path = _snapshot?.DatabasePath ?? Path;
        var name = System.IO.Path.GetFileName(Path);
        if (!File.Exists(path))
            throw new HostException(HostException.NotFound, $"The file '{path}' does not exist.");

        var header = new byte[8];
        using (var stream = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite))
            stream.ReadAtLeast(header, header.Length, throwOnEndOfStream: false);
        var firstWord = BinaryPrimitives.ReadUInt32LittleEndian(header);

        IsEncrypted = firstWord == EncryptedMagic;
        if (IsEncrypted)
        {
            if (header[KeyDerivationOffset] == MasterKeyDerivation) return OpenWithMasterKey(path, name);
            if (string.IsNullOrEmpty(_passphrase))
                throw new HostException(HostException.PassphraseRequired, $"'{name}' is encrypted.");
            try
            {
                return new BLiteEngine(path, new CryptoOptions(_passphrase),
                    baseConfig: new PageFileConfig { AllowMultiProcessAccess = IsShared(System.IO.Path.ChangeExtension(path, ".wal")), LockTimeout = s_lockTimeout });
            }
            catch (CryptographicException ex)
            {
                throw new HostException(HostException.WrongPassphrase,
                    $"'{name}' cannot be decrypted with this passphrase.", ex);
            }
        }

        // A plain database starts with page 0, whose id is 0. The engine would take some other
        // files for new databases and write to them, so refuse them here (SQLite also uses .db).
        if (firstWord != 0 || PageFileConfig.DetectFromFile(path) is not { } config)
            throw new HostException(HostException.NotBLite, $"'{name}' is not a BLite database.");

        var walPath = config.WalPath ?? System.IO.Path.ChangeExtension(path, ".wal");
        return new BLiteEngine(path, config with { AllowMultiProcessAccess = IsShared(walPath), LockTimeout = s_lockTimeout });
    }

    private BLiteEngine OpenWithMasterKey(string path, string name)
    {
        if (string.IsNullOrEmpty(_passphrase))
            throw new HostException(HostException.MasterKeyRequired, $"'{name}' is encrypted with a master key.");
        var key = ParseMasterKey(_passphrase)
            ?? throw new HostException(HostException.WrongMasterKey, "A master key is 32 bytes: 64 hexadecimal digits, or 44 characters of Base64.");
        try
        {
            return new BLiteEngine(path, CryptoOptions.FromMasterKey(key), baseConfig: DetectEncryptedPages(path) with
            {
                AllowMultiProcessAccess = IsShared(PageFileConfig.Server(path).WalPath!),
                LockTimeout = s_lockTimeout,
            });
        }
        catch (CryptographicException ex)
        {
            throw new HostException(HostException.WrongMasterKey, $"'{name}' cannot be decrypted with this key.", ex);
        }
        finally
        {
            CryptographicOperations.ZeroMemory(key);
        }
    }

    /// <summary>
    /// The page size of an encrypted file. Its pages cannot be read without the key, but each of
    /// them is longer than a plain one, so the length of the file only fits the right size.
    /// </summary>
    private static PageFileConfig DetectEncryptedPages(string path)
    {
        using var crypto = new AesGcmCryptoProvider(new CryptoOptions("unused"));
        var length = new FileInfo(path).Length - crypto.FileHeaderSize;
        PageFileConfig[] sizes = [PageFileConfig.Default, PageFileConfig.Small, PageFileConfig.Large];
        return sizes.FirstOrDefault(config => length % (config.PageSize + crypto.PageOverhead) == 0, PageFileConfig.Default);
    }

    private static byte[]? ParseMasterKey(string text)
    {
        const int size = 32;
        text = text.Trim();
        if (text.Length == size * 2 && text.All(char.IsAsciiHexDigit)) return Convert.FromHexString(text);
        var key = new byte[size + 3];
        return Convert.TryFromBase64String(text, key, out var length) && length == size ? key[..size] : null;
    }

    /// <summary>
    /// Whether applications share this database between processes: they leave a <c>.wal-shm</c>
    /// file next to the log. Then the database must be opened the same way, and can be while they
    /// run. Otherwise it is opened exclusively, which no other process can interfere with.
    /// </summary>
    private static bool IsShared(string walPath) => File.Exists(walPath + "-shm");
}

using System.Diagnostics;
using System.Globalization;

namespace BLite.VSCode.Host;

/// <summary>
/// A private copy of a database and its companion files in a temporary directory.
/// <para>
/// Used for read-only connections. The engine cannot open a database without a chance of
/// changing it: opening replays the write-ahead log into the data file and truncates it,
/// whatever <c>PageFileConfig.Access</c> says. Only working on a copy leaves the files alone.
/// </para>
/// </summary>
public sealed class DatabaseSnapshot : IDisposable
{
    private const string DirectoryPrefix = "blite-vscode-";

    private readonly string _directory;

    private DatabaseSnapshot(string directory, string databasePath)
    {
        _directory = directory;
        DatabasePath = databasePath;
    }

    /// <summary>Path of the copied main database file.</summary>
    public string DatabasePath { get; }

    /// <summary>
    /// Copies the database. Every file is held with an exclusive lock until all of them are
    /// copied, so the copy is consistent: an application that has the database open, or opens it
    /// meanwhile, excludes us or is excluded by us.
    /// </summary>
    /// <exception cref="HostException">The database is missing or open in another process.</exception>
    public static DatabaseSnapshot Create(string sourcePath)
    {
        sourcePath = Path.GetFullPath(sourcePath);
        if (!File.Exists(sourcePath))
            throw new HostException(HostException.NotFound, $"The file '{sourcePath}' does not exist.");

        var sourceDirectory = Path.GetDirectoryName(sourcePath)!;
        var locked = new List<(string RelativePath, FileStream Stream)>();
        string? directory = null;
        try
        {
            // The main file first: the engine opens it before the others, so holding it keeps
            // the database from being opened while the companion files are listed.
            locked.Add((Path.GetFileName(sourcePath), OpenExclusive(sourcePath)));
            foreach (var companion in CompanionFiles(sourcePath))
                locked.Add((Path.GetRelativePath(sourceDirectory, companion), OpenExclusive(companion)));

            // Created with access for the current user only, as the copy holds the user's data.
            directory = Directory.CreateTempSubdirectory(
                $"{DirectoryPrefix}{Environment.ProcessId.ToString(CultureInfo.InvariantCulture)}-").FullName;

            foreach (var (relativePath, stream) in locked)
            {
                var destination = Path.Combine(directory, relativePath);
                Directory.CreateDirectory(Path.GetDirectoryName(destination)!);
                using var output = new FileStream(destination, FileMode.CreateNew, FileAccess.Write, FileShare.None);
                stream.CopyTo(output, 1024 * 1024);
            }

            return new DatabaseSnapshot(directory, Path.Combine(directory, Path.GetFileName(sourcePath)));
        }
        catch
        {
            if (directory != null) TryDelete(directory);
            throw;
        }
        finally
        {
            foreach (var (_, stream) in locked) stream.Dispose();
        }
    }

    /// <summary>Deletes copies left behind by hosts that were killed before they could clean up.</summary>
    public static void DeleteStale()
    {
        try
        {
            foreach (var directory in Directory.EnumerateDirectories(Path.GetTempPath(), DirectoryPrefix + "*"))
            {
                var pid = Path.GetFileName(directory)[DirectoryPrefix.Length..].Split('-')[0];
                if (int.TryParse(pid, NumberStyles.None, CultureInfo.InvariantCulture, out var id) && !IsRunning(id))
                    TryDelete(directory);
            }
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            // Best effort: the copies stay until the system cleans its temporary directory.
        }
    }

    public void Dispose() => TryDelete(_directory);

    /// <summary>
    /// The files that may belong to the database, in the layouts that
    /// <c>PageFileConfig.DetectFromFile</c> recognises. The <c>.wal-shm</c> file is left out:
    /// it only coordinates running processes.
    /// </summary>
    internal static IEnumerable<string> CompanionFiles(string databasePath)
    {
        var directory = Path.GetDirectoryName(databasePath)!;
        var name = Path.GetFileNameWithoutExtension(databasePath);

        string[] candidates =
        [
            Path.ChangeExtension(databasePath, ".wal"),
            Path.ChangeExtension(databasePath, ".idx"),
            Path.Combine(directory, "wal", name + ".wal"),
        ];
        foreach (var candidate in candidates)
            if (candidate != databasePath && File.Exists(candidate))
                yield return candidate;

        var collections = Path.Combine(directory, "collections", name);
        if (Directory.Exists(collections))
            foreach (var file in Directory.EnumerateFiles(collections))
                yield return file;
    }

    private static FileStream OpenExclusive(string path)
    {
        try
        {
            return new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.None);
        }
        // Only the base type: a missing file or directory has a type of its own.
        catch (IOException ex) when (ex.GetType() == typeof(IOException))
        {
            throw new HostException(HostException.Busy,
                $"'{Path.GetFileName(path)}' is in use by another process. Close the application that has the database open and try again.", ex);
        }
    }

    private static bool IsRunning(int processId)
    {
        try
        {
            using var process = Process.GetProcessById(processId);
            return !process.HasExited;
        }
        catch (ArgumentException)
        {
            return false;
        }
        catch (Exception)
        {
            return true; // Cannot tell, so leave its files alone.
        }
    }

    private static void TryDelete(string directory)
    {
        try
        {
            Directory.Delete(directory, recursive: true);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            Console.Error.WriteLine($"Could not delete '{directory}': {ex.Message}");
        }
    }
}

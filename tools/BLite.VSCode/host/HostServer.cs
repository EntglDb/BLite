using System.Collections.Concurrent;
using System.Text.Json;
using System.Text.Json.Serialization;
using BLite.Core;

namespace BLite.VSCode.Host;

/// <summary>
/// Serves the extension over a pair of streams, one JSON message per line.
/// <para>
/// A request is <c>{"id": 1, "method": "query", "params": {…}}</c>. Its response has the same id
/// and either <c>result</c> or <c>error: {code, message}</c>. A long operation also sends
/// <c>{"id": 1, "progress": 500}</c>. <c>{"id": 1, "method": "cancel"}</c> cancels request 1.
/// Requests for different databases run at the same time, those for one database in turn.
/// </para>
/// </summary>
public sealed class HostServer(TextReader input, TextWriter output) : IAsyncDisposable
{
    private static readonly JsonSerializerOptions s_json = new(JsonSerializerDefaults.Web)
    {
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
    };

    // Keyed by the path the extension sent.
    private readonly ConcurrentDictionary<string, DatabaseConnection> _connections = new();
    // Kept while a database is reconnected, such as after switching it to read-only and back.
    private readonly ConcurrentDictionary<string, UndoLog> _undo = new();
    private readonly ConcurrentDictionary<int, CancellationTokenSource> _running = new();
    private readonly SemaphoreSlim _outputLock = new(1, 1);

    private sealed record Request(int Id, string Method, Params? Params);

    private sealed record Params(
        string Path, string? Passphrase, bool ReadOnly, string? Collection, string? Filter, string? Sort, int Skip, int Take,
        string? Key, string[]? Keys, string? Json, string? Version, string? Field, string? Text, string? Name, string? Type,
        bool Unique, int Dimensions, string? Metric, string? File, string? Format, bool Replace,
        string[]? Expand, int? Id)
    {
        public string RequiredCollection => Collection ?? throw Missing(nameof(Collection));
        public string RequiredKey => Key ?? throw Missing(nameof(Key));
        public string RequiredField => Field ?? throw Missing(nameof(Field));
        public string RequiredJson => Json ?? throw Missing(nameof(Json));
        public string RequiredName => Name ?? throw Missing(nameof(Name));
        public string RequiredType => Type ?? throw Missing(nameof(Type));
        public string RequiredFile => File ?? throw Missing(nameof(File));

        /// <summary>Changing every document has to be asked for with an empty filter, not by leaving both out.</summary>
        public string? RequiredFilterWithoutKeys => Keys != null ? null : Filter ?? throw Missing(nameof(Filter));

        private static HostException Missing(string name) => new(HostException.BadRequest, $"Missing '{name}'.");
    }

    private sealed record Error(string Code, string Message);

    /// <summary>Handles requests until the input ends, which is when the extension goes away.</summary>
    public async Task RunAsync()
    {
        var tasks = new ConcurrentDictionary<Task, byte>();
        while (await input.ReadLineAsync() is { } line)
        {
            if (line.Length == 0) continue;
            var request = JsonSerializer.Deserialize<Request>(line, s_json)!;
            if (request.Method == "cancel")
            {
                if (_running.TryGetValue(request.Id, out var cancelled)) cancelled.Cancel();
                continue;
            }

            // Registered here, so that a cancellation read next finds it.
            var cancellation = new CancellationTokenSource();
            _running[request.Id] = cancellation;
            var task = Task.Run(() => HandleAsync(request, cancellation));
            tasks.TryAdd(task, 0);
            _ = task.ContinueWith(done => tasks.TryRemove(done, out _), TaskScheduler.Default);
        }
        foreach (var cancellation in _running.Values) cancellation.Cancel();
        await Task.WhenAll(tasks.Keys);
    }

    public async ValueTask DisposeAsync()
    {
        foreach (var connection in _connections.Values) await connection.DisposeAsync();
        _connections.Clear();
    }

    private async Task HandleAsync(Request request, CancellationTokenSource cancellation)
    {
        object response;
        try
        {
            var parameters = request.Params ?? throw new HostException(HostException.BadRequest, "Missing 'params'.");
            response = new { request.Id, Result = await InvokeAsync(request.Id, request.Method, parameters, cancellation.Token) };
        }
        catch (HostException ex)
        {
            response = new { request.Id, Error = new Error(ex.Code, ex.Message) };
        }
        catch (OperationCanceledException)
        {
            response = new { request.Id, Error = new Error(HostException.Cancelled, "Cancelled.") };
        }
        catch (Exception ex)
        {
            Console.Error.WriteLine($"{request.Method}: {ex}");
            response = new { request.Id, Error = new Error("error", ex.Message) };
        }
        finally
        {
            _running.TryRemove(request.Id, out _);
        }
        await SendAsync(response);
        cancellation.Dispose();
    }

    private async Task SendAsync(object message)
    {
        var line = JsonSerializer.Serialize(message, s_json);
        await _outputLock.WaitAsync();
        try
        {
            await output.WriteLineAsync(line);
            await output.FlushAsync();
        }
        catch (IOException)
        {
            // The extension is gone; the input ends too.
        }
        finally
        {
            _outputLock.Release();
        }
    }

    private async Task<object> InvokeAsync(int id, string method, Params p, CancellationToken ct)
    {
        void Report(long count) => _ = SendAsync(new { Id = id, Progress = count });

        switch (method)
        {
            case "create":
                DatabaseConnection.Create(p.Path, p.Passphrase);
                return await ConnectAsync(p, ct);
            case "open":
                return await ConnectAsync(p, ct);
            case "close":
                if (_connections.TryRemove(p.Path, out var closing)) await closing.DisposeAsync();
                _undo.TryRemove(p.Path, out _);
                return Done;
            case "info":
                return await UseAsync(engine => Operations.GetInfoAsync(engine, Connection(p), ct));

            case "fields":
                return await UseAsync(engine => Operations.GetFieldsAsync(engine, p.RequiredCollection, ct));
            case "class":
                return await UseAsync(engine => Operations.WriteClassAsync(engine, p.RequiredCollection, ct));
            case "query":
                return await UseAsync(engine => Operations.QueryAsync(engine, p.RequiredCollection, p.Filter, p.Sort, p.Skip, p.Take, p.Expand ?? [], ct));
            case "measure":
                return await UseAsync(engine => Operations.MeasureAsync(engine, p.RequiredCollection, p.Keys, p.Filter, ct));
            case "count":
                return await UseAsync(engine => Operations.CountAsync(engine, p.RequiredCollection, p.Filter, ct));
            case "read":
                return await UseAsync(engine => Operations.ReadAsync(engine, p.RequiredCollection, p.RequiredKey, ct));
            case "export":
                return await UseAsync(engine => Operations.ExportAsync(engine, p.RequiredCollection, p.Filter, p.Sort, p.RequiredFile, p.Format ?? "json", Report, ct));
            case "kvList":
                return await ReadAsync(Operations.ListKeys);
            case "kvGet":
                return await ReadAsync(engine => Operations.GetKeyValue(engine, p.RequiredKey));
            case "backup":
                return await UseAsync(async engine =>
                {
                    await engine.BackupAsync(p.RequiredFile, ct);
                    return Done;
                });
        }

        if (Connection(p).IsReadOnly)
            throw new HostException(HostException.ReadOnly, "The database is open read-only.");
        var undo = _undo.GetOrAdd(p.Path, _ => new UndoLog());
        switch (method)
        {
            case "insert":
                return await UseAsync(engine => Operations.InsertAsync(engine, undo, p.RequiredCollection, p.RequiredJson, ct));
            case "replace":
                return await UseAsync(engine => Operations.ReplaceAsync(engine, undo, p.RequiredCollection, p.RequiredKey, p.RequiredJson, p.Version, ct));
            case "setField":
                return await UseAsync(engine => Operations.SetFieldAsync(engine, undo, p.RequiredCollection, p.RequiredKey, p.RequiredField, p.Text, p.Version, p.Expand ?? [], ct));
            case "delete":
                return await UseAsync(engine => Operations.DeleteAsync(engine, undo, p.RequiredCollection, p.Keys, p.RequiredFilterWithoutKeys, Report, ct));
            case "setFieldInMany":
                return await UseAsync(engine => Operations.SetFieldInManyAsync(
                    engine, undo, p.RequiredCollection, p.Keys, p.RequiredFilterWithoutKeys, p.RequiredField, p.Text, Report, ct));
            case "undo":
            case "redo":
                return await UseAsync(async engine =>
                    await Operations.RevertAsync(engine, undo, p.RequiredCollection, p.Id, method == "redo", ct) ?? Done);
            case "import":
                return await UseAsync(engine => Operations.ImportAsync(engine, p.RequiredCollection, p.RequiredFile, p.Replace, Report, ct));
            case "createCollection":
                return await ReadAsync(engine => { Operations.CreateCollection(engine, p.RequiredCollection); return Done; });
            case "dropCollection":
                return await ReadAsync(engine => { Operations.DropCollection(engine, p.RequiredCollection); undo.Forget(p.RequiredCollection); return Done; });
            case "truncate":
                return await UseAsync(async engine =>
                {
                    var count = await Operations.TruncateAsync(engine, p.RequiredCollection, ct);
                    undo.Forget(p.RequiredCollection);
                    return count;
                });
            case "createIndex":
                return await UseAsync(async engine =>
                {
                    await Operations.CreateIndexAsync(engine, p.RequiredCollection, p.RequiredField, p.RequiredType, p.Name, p.Unique, p.Dimensions, p.Metric);
                    return Done;
                });
            case "dropIndex":
                return await ReadAsync(engine => { Operations.DropIndex(engine, p.RequiredCollection, p.RequiredName); return Done; });
            case "kvCreate":
                return await ReadAsync(engine => Operations.CreateKeyValue(engine, p.RequiredKey, p.Text ?? ""));
            case "kvSet":
                return await ReadAsync(engine => Operations.SetKeyValue(engine, p.RequiredKey, p.Text ?? "", p.Version));
            case "kvDelete":
                return await ReadAsync(engine => { Operations.DeleteKeyValue(engine, p.RequiredKey); return Done; });
            case "vacuum":
                return await UseAsync(async engine =>
                {
                    await engine.VacuumAsync(ct: ct);
                    await engine.CheckpointAsync();
                    return Operations.GetSize(p.Path);
                });
            case "checkpoint":
                return await UseAsync(async engine =>
                {
                    await engine.CheckpointAsync();
                    return Done;
                });
            default:
                throw new HostException(HostException.BadRequest, $"Unknown method '{method}'.");
        }

        async Task<object> UseAsync<T>(Func<BLiteEngine, Task<T>> operation) where T : notnull
            => await Connection(p).UseAsync((engine, _) => operation(engine), ct);

        Task<object> ReadAsync<T>(Func<BLiteEngine, T> operation) where T : notnull
            => UseAsync(engine => Task.FromResult(operation(engine)));
    }

    private static readonly object Done = new();

    /// <summary>
    /// Opens a database or, for a read-only one, takes a new copy of it. The connection it
    /// replaces is closed only once the new one works.
    /// </summary>
    private async Task<object> ConnectAsync(Params p, CancellationToken ct)
    {
        // The engine may still be open from the last operation, and would lock us out.
        if (_connections.TryGetValue(p.Path, out var current)) await current.ReleaseAsync();
        var connection = await DatabaseConnection.OpenAsync(p.Path, p.Passphrase, p.ReadOnly, ct);
        try
        {
            var info = await connection.UseAsync((engine, token) => Operations.GetInfoAsync(engine, connection, token), ct);
            DatabaseConnection? previous = null;
            _connections.AddOrUpdate(p.Path, connection, (_, old) => { previous = old; return connection; });
            if (previous != null) await previous.DisposeAsync();
            return info;
        }
        catch
        {
            await connection.DisposeAsync();
            throw;
        }
    }

    private DatabaseConnection Connection(Params p)
        => _connections.TryGetValue(p.Path, out var connection)
            ? connection
            : throw new HostException(HostException.NotOpen, "The database is not open.");
}

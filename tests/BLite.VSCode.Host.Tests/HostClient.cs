using System.Collections.Concurrent;
using System.IO.Pipelines;
using System.Text.Json;
using System.Text.Json.Nodes;
using BLite.VSCode.Host;

namespace BLite.VSCode.Host.Tests;

/// <summary>Talks to a <see cref="HostServer"/> as the extension does.</summary>
internal sealed class HostClient : IAsyncDisposable
{
    private readonly StreamWriter _requests;
    private readonly HostServer _server;
    private readonly Task _serving;
    private readonly Task _receiving;
    private readonly ConcurrentDictionary<int, TaskCompletionSource<JsonNode>> _pending = new();
    private int _nextId;

    public HostClient()
    {
        var input = new Pipe();
        var output = new Pipe();
        _requests = new StreamWriter(input.Writer.AsStream()) { AutoFlush = true };
        _server = new HostServer(new StreamReader(input.Reader.AsStream()), new StreamWriter(output.Writer.AsStream()));
        _serving = _server.RunAsync();
        _receiving = ReceiveAsync(new StreamReader(output.Reader.AsStream()));
        Stop = async () =>
        {
            await _requests.DisposeAsync();
            await _serving;
            await _server.DisposeAsync();
            await output.Writer.CompleteAsync();
            await _receiving;
        };
    }

    private Func<Task> Stop { get; }

    public ConcurrentQueue<long> Progress { get; } = new();

    public async Task<JsonNode> SendAsync(string method, object parameters, Action<int>? onSent = null)
    {
        var id = Interlocked.Increment(ref _nextId);
        var pending = _pending[id] = new TaskCompletionSource<JsonNode>(TaskCreationOptions.RunContinuationsAsynchronously);
        await _requests.WriteLineAsync(JsonSerializer.Serialize(new { id, method, @params = parameters }));
        onSent?.Invoke(id);
        var response = await pending.Task.WaitAsync(TimeSpan.FromSeconds(30));
        if (response["error"] is { } error)
            throw new HostException((string)error["code"]!, (string)error["message"]!);
        return response["result"]!;
    }

    public async Task<string> FailAsync(string method, object parameters)
        => (await Assert.ThrowsAsync<HostException>(() => SendAsync(method, parameters))).Code;

    public Task CancelAsync(int id) => _requests.WriteLineAsync($$"""{"id":{{id}},"method":"cancel"}""");

    public async ValueTask DisposeAsync() => await Stop();

    private async Task ReceiveAsync(StreamReader responses)
    {
        while (await responses.ReadLineAsync() is { } line)
        {
            var message = JsonNode.Parse(line)!;
            if (message["progress"] is { } progress) Progress.Enqueue((long)progress);
            else if (_pending.TryRemove((int)message["id"]!, out var pending)) pending.SetResult(message);
        }
    }
}

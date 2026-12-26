using System.Text;
using BLite.VSCode.Host;

var utf8 = new UTF8Encoding(encoderShouldEmitUTF8Identifier: false);
using var input = new StreamReader(Console.OpenStandardInput(), utf8);
using var output = new StreamWriter(Console.OpenStandardOutput(), utf8);

// Standard output carries the protocol, so anything a library prints must go elsewhere.
Console.SetOut(Console.Error);

DatabaseSnapshot.DeleteStale();
await using var server = new HostServer(input, output);
await server.RunAsync();

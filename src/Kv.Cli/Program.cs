using Kv.Client;

const string Usage = """
    usage: keel [--endpoints URL,URL,...] <command>

    commands:
      put <key> <value>      write a value (committed on a majority before it returns)
      get <key> [--stale]    read; linearizable by default, --stale reads the contacted node's local copy
      delete <key>           remove a key
      status                 show every node's role, term and log position

    endpoints default to $KEEL_ENDPOINTS, else http://localhost:7001,http://localhost:7002,http://localhost:7003
    """;

var rest = new List<string>();
string endpointList = Environment.GetEnvironmentVariable("KEEL_ENDPOINTS") ?? "http://localhost:7001,http://localhost:7002,http://localhost:7003";
bool stale = false;
for (int i = 0; i < args.Length; i++)
{
    switch (args[i])
    {
        case "--endpoints" or "-e" when i + 1 < args.Length:
            endpointList = args[++i];
            break;
        case "--stale":
            stale = true;
            break;
        case "--help" or "-h":
            Console.WriteLine(Usage);
            return 0;
        default:
            rest.Add(args[i]);
            break;
    }
}

var endpoints = endpointList.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
using var client = new KvClient(endpoints);
using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };

try
{
    switch (rest)
    {
        case ["put", var key, var value]:
            long index = await client.PutAsync(key, value, cts.Token);
            Console.WriteLine($"OK (committed at index {index} via {client.CurrentLeader})");
            return 0;

        case ["get", var key]:
            string? found = await client.GetAsync(key, stale, cts.Token);
            if (found is null)
            {
                Console.Error.WriteLine("(not found)");
                return 1;
            }
            Console.WriteLine(found);
            return 0;

        case ["delete" or "del", var key]:
            await client.DeleteAsync(key, cts.Token);
            Console.WriteLine("OK");
            return 0;

        case ["status"]:
            Console.WriteLine($"{"node",-28} {"role",-12} {"term",5} {"leader",6} {"commit",8} {"applied",8} {"last",8} {"snapshot",8}");
            foreach (string endpoint in endpoints)
            {
                try
                {
                    var s = await client.StatusAsync(endpoint, cts.Token);
                    Console.WriteLine($"{endpoint,-28} {s.Role,-12} {s.Term,5} {s.LeaderId,6} {s.CommitIndex,8} {s.AppliedIndex,8} {s.LastIndex,8} {s.SnapshotIndex,8}");
                }
                catch (Exception ex) when (ex is Grpc.Core.RpcException or HttpRequestException)
                {
                    Console.WriteLine($"{endpoint,-28} unreachable");
                }
            }
            return 0;

        default:
            Console.Error.WriteLine(Usage);
            return 2;
    }
}
catch (TimeoutException ex)
{
    Console.Error.WriteLine($"error: {ex.Message} ({ex.InnerException?.Message})");
    return 3;
}
catch (Grpc.Core.RpcException ex) when (ex.StatusCode == Grpc.Core.StatusCode.InvalidArgument)
{
    Console.Error.WriteLine($"error: {ex.Status.Detail}");
    return 2;
}
catch (OperationCanceledException)
{
    return 130;
}

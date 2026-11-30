using System.Diagnostics;
using Kv.Storage.CrashWriter;
using Kv.Storage.Lsm;
using Xunit.Abstractions;

namespace Kv.Storage.Tests;

/// <summary>
/// The real thing: a child process writes the seeded workload, printing each batch index once the
/// write is durable, and is killed at a random moment (often mid-flush or mid-compaction). On reopen
/// the store must equal the workload applied up to the last acknowledged batch, or one batch further
/// (a write can be durable before its ack is printed). Nothing else is acceptable.
/// </summary>
public class ProcessKillTests(ITestOutputHelper output) : IDisposable
{
    private readonly TempDir _dir = new();

    public void Dispose() => _dir.Dispose();

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(4)]
    [InlineData(5)]
    [InlineData(6)]
    [InlineData(7)]
    [InlineData(8)]
    public async Task Store_recovers_acknowledged_writes_after_kill(int seed)
    {
        var rng = new Random(seed);
        string storeDir = Path.Combine(_dir.Path, "store");
        int durable = 0; // number of workload batches known to be in the store

        // Kill the same store several times in a row: recovery must also survive crashes of a recovered store.
        for (int life = 0; life < 3; life++)
        {
            int killAfter = durable + rng.Next(30, 600);
            int acked = await RunAndKill(storeDir, seed, start: durable, killAfter);
            output.WriteLine($"life {life}: resumed at {durable}, killed after ack {acked}");

            var batches = Workload.Batches(seed).Take(acked + 2).ToList();
            var atAck = new Model();
            foreach (var b in batches.Take(acked + 1)) atAck.Apply(b);
            var oneMore = atAck.Clone();
            oneMore.Apply(batches[acked + 1]);

            using var store = LsmStore.Open(Workload.Options(storeDir));
            var actual = store.Scan().ToList();
            if (oneMore.SameAs(actual)) durable = acked + 2;
            else if (atAck.SameAs(actual)) durable = acked + 1;
            else Assert.Fail($"seed {seed}, life {life}: state after kill matches neither batch {acked} nor {acked + 1}");
            output.WriteLine($"  recovered {actual.Count} keys, stats {store.GetStats()}");
        }
    }

    /// <summary>Starts the writer, kills it after it acknowledges <paramref name="killAfter"/> batches, returns the last ack seen.</summary>
    private static async Task<int> RunAndKill(string storeDir, int seed, int start, int killAfter)
    {
        var psi = new ProcessStartInfo(DotnetHost(), $"\"{CrashWriterDll()}\" \"{storeDir}\" {seed} {start}")
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
        };

        int lastAck = -1;
        var reachedTarget = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var process = new Process { StartInfo = psi };
        process.OutputDataReceived += (_, e) =>
        {
            if (e.Data is null || !int.TryParse(e.Data, out int ack)) return;
            Volatile.Write(ref lastAck, Math.Max(Volatile.Read(ref lastAck), ack));
            if (ack >= killAfter) reachedTarget.TrySetResult();
        };
        var stderr = new System.Text.StringBuilder();
        process.ErrorDataReceived += (_, e) => { if (e.Data is not null) lock (stderr) stderr.AppendLine(e.Data); };

        process.Start();
        process.BeginOutputReadLine();
        process.BeginErrorReadLine();

        var finished = await Task.WhenAny(reachedTarget.Task, process.WaitForExitAsync(), Task.Delay(TimeSpan.FromSeconds(60)));
        if (finished != reachedTarget.Task)
        {
            if (!process.HasExited) process.Kill(entireProcessTree: true);
            throw new Xunit.Sdk.XunitException($"crash writer did not reach ack {killAfter} (last {lastAck}). stderr:\n{stderr}");
        }

        process.Kill(entireProcessTree: true);
        await process.WaitForExitAsync(); // also drains buffered stdout, so lastAck is final
        return Volatile.Read(ref lastAck);
    }

    private static string DotnetHost() =>
        Environment.GetEnvironmentVariable("DOTNET_HOST_PATH") is { Length: > 0 } host && File.Exists(host) ? host : "dotnet";

    private static string CrashWriterDll()
    {
        // tests/Kv.Storage.Tests/bin/<Configuration>/net10.0/ → tests/Kv.Storage.CrashWriter/bin/<Configuration>/net10.0/
        string baseDir = AppContext.BaseDirectory.TrimEnd(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar);
        string tfm = Path.GetFileName(baseDir);
        string configuration = Path.GetFileName(Path.GetDirectoryName(baseDir)!);
        string testsDir = Path.GetFullPath(Path.Combine(baseDir, "..", "..", "..", ".."));
        string dll = Path.Combine(testsDir, "Kv.Storage.CrashWriter", "bin", configuration, tfm, "Kv.Storage.CrashWriter.dll");
        if (!File.Exists(dll)) throw new FileNotFoundException("Build the solution first: crash writer not found.", dll);
        return dll;
    }
}

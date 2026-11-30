using Kv.Simulator;
using Xunit.Abstractions;

namespace Kv.Simulation.Tests;

/// <summary>
/// Deterministic simulation testing. Each seed is a complete chaos run of a 5-node cluster with
/// crashes, restarts, partitions, leader isolation, link cuts, loss, duplication and reordering;
/// the resulting client history must be linearizable and the cluster must recover and converge.
/// <para>
/// Replay a failure exactly:  <c>SIM_SEED=1234 dotnet test tests/Kv.Simulation</c><br/>
/// Run more seeds (CI nightly): <c>SIM_SEEDS=500 dotnet test tests/Kv.Simulation</c>
/// </para>
/// </summary>
public class SimulationTests(ITestOutputHelper output)
{
    public static TheoryData<int> Seeds()
    {
        var data = new TheoryData<int>();
        if (int.TryParse(Environment.GetEnvironmentVariable("SIM_SEED"), out int single))
        {
            data.Add(single);
            return data;
        }
        int count = int.TryParse(Environment.GetEnvironmentVariable("SIM_SEEDS"), out int n) ? n : 40;
        int first = int.TryParse(Environment.GetEnvironmentVariable("SIM_FIRST_SEED"), out int f) ? f : 1;
        for (int seed = first; seed < first + count; seed++) data.Add(seed);
        return data;
    }

    [Theory]
    [MemberData(nameof(Seeds))]
    public void A_seeded_chaos_run_is_safe_linearizable_and_recovers(int seed)
    {
        SimulationResult result;
        try
        {
            result = Kv.Simulator.Simulation.Run(new SimulationOptions { Seed = seed });
        }
        catch (SafetyViolationException ex)
        {
            Assert.Fail($"{ex.Message}\nReplay with SIM_SEED={seed}");
            return;
        }

        output.WriteLine(result.Summary);
        if (!result.Linearizability.Linearizable || !result.Converged || result.OpsCompletedAfterChaos == 0)
        {
            string report = WriteReport(result);
            Assert.Fail($"{result.Summary}\n{result.Linearizability.Describe()}\nFull report: {report}\nReplay with SIM_SEED={seed}");
        }
        Assert.True(result.OpsCompleted > 100, $"only {result.OpsCompleted} operations completed; scenario too hostile to test much");
    }

    [Fact]
    public void The_same_seed_replays_the_exact_same_run()
    {
        var a = Kv.Simulator.Simulation.Run(new SimulationOptions { Seed = 77 });
        var b = Kv.Simulator.Simulation.Run(new SimulationOptions { Seed = 77 });
        var c = Kv.Simulator.Simulation.Run(new SimulationOptions { Seed = 78 });
        Assert.Equal(a.Fingerprint, b.Fingerprint);
        Assert.Equal(a.History.Count, b.History.Count);
        Assert.Equal(a.Timeline, b.Timeline);
        Assert.NotEqual(a.Fingerprint, c.Fingerprint);
    }

    [Fact]
    public void The_checker_catches_stale_reads_when_reads_skip_ReadIndex()
    {
        // Sanity check of the whole pipeline: with reads served from any node's local copy, partitions
        // and lagging followers produce stale reads, and the checker must notice.
        int caught = 0;
        for (int seed = 1; seed <= 20 && caught == 0; seed++)
        {
            var result = Kv.Simulator.Simulation.Run(new SimulationOptions
            {
                Seed = seed,
                Client = new SimClientOptions { UnsafeLocalReads = true },
            });
            if (!result.Linearizability.Linearizable)
            {
                caught++;
                output.WriteLine($"seed {seed}: {result.Linearizability.Describe()}");
            }
        }
        Assert.True(caught > 0, "unsafe local reads went undetected across 20 seeds");
    }

    [Fact]
    public void Without_faults_the_cluster_elects_once_and_never_gives_up_an_operation()
    {
        var result = Kv.Simulator.Simulation.Run(new SimulationOptions
        {
            Seed = 3,
            MeanFaultIntervalMs = int.MaxValue / 4, // no faults
            Cluster = new SimClusterOptions(),
        });
        Assert.True(result.Linearizability.Linearizable);
        Assert.Equal(0, result.OpsGivenUp);
        Assert.True(result.Elections <= 2, $"{result.Elections} elections without any fault");
        Assert.True(result.Converged);
    }

    private static string WriteReport(SimulationResult result)
    {
        string dir = Path.Combine(AppContext.BaseDirectory, "sim-failures");
        Directory.CreateDirectory(dir);
        string path = Path.Combine(dir, $"seed-{result.Seed}.txt");
        File.WriteAllLines(path, [
            result.Summary, "", "Fault timeline:", .. result.Timeline, "",
            result.Linearizability.Describe(), "", "Full history:", .. result.History.OrderBy(o => o.Call).Select(o => o.ToString()),
        ]);
        return path;
    }
}

using Kv.Simulator;
using Kv.Simulator.Checking;

namespace Kv.Simulation.Tests;

/// <summary>The checker is the oracle for everything else, so it gets its own known-answer tests.</summary>
public class CheckerTests
{
    private const long Never = long.MaxValue;
    private int _id;

    private Operation Put(string value, long call, long ret, string key = "x") => new(_id++, 1, OpKind.Put, key, value, null, call, ret);
    private Operation Del(long call, long ret, string key = "x") => new(_id++, 1, OpKind.Delete, key, null, null, call, ret);
    private Operation Get(string? output, long call, long ret, string key = "x") => new(_id++, 2, OpKind.Get, key, null, output, call, ret);

    [Fact]
    public void A_sequential_history_is_linearizable()
    {
        var h = new[] { Get(null, 0, 1), Put("a", 2, 3), Get("a", 4, 5), Del(6, 7), Get(null, 8, 9) };
        Assert.True(LinearizabilityChecker.Check(h).Linearizable);
    }

    [Fact]
    public void Reading_an_old_value_after_a_completed_write_is_not_linearizable()
    {
        var h = new[] { Put("a", 0, 10), Put("b", 20, 30), Get("a", 40, 50) };
        var result = LinearizabilityChecker.Check(h);
        Assert.False(result.Linearizable);
        Assert.Equal("x", result.FailingKey);
    }

    [Fact]
    public void A_read_concurrent_with_a_write_may_see_either_value()
    {
        Assert.True(LinearizabilityChecker.Check([Put("a", 0, 10), Put("b", 20, 40), Get("a", 25, 30)]).Linearizable);
        Assert.True(LinearizabilityChecker.Check([Put("a", 0, 10), Put("b", 20, 40), Get("b", 25, 30)]).Linearizable);
    }

    [Fact]
    public void A_value_nobody_wrote_is_not_linearizable()
    {
        Assert.False(LinearizabilityChecker.Check([Put("a", 0, 10), Get("zzz", 20, 30)]).Linearizable);
    }

    [Fact]
    public void Reads_cannot_flip_back_and_forth_between_concurrent_writes()
    {
        // Both writes overlap all reads, but after seeing b, then a, seeing b again needs b written twice.
        var h = new[] { Put("a", 0, 100), Put("b", 0, 100), Get("b", 10, 20), Get("a", 30, 40), Get("b", 50, 60) };
        Assert.False(LinearizabilityChecker.Check(h).Linearizable);
        var ok = new[] { Put("a", 0, 100), Put("b", 0, 100), Get("b", 10, 20), Get("a", 30, 40), Get("a", 50, 60) };
        Assert.True(LinearizabilityChecker.Check(ok).Linearizable);
    }

    [Fact]
    public void A_write_with_unknown_outcome_may_or_may_not_have_happened()
    {
        Assert.True(LinearizabilityChecker.Check([Put("a", 0, Never), Get(null, 10, 20)]).Linearizable);
        Assert.True(LinearizabilityChecker.Check([Put("a", 0, Never), Get("a", 10, 20)]).Linearizable);
        // …but once observed it can't be un-observed.
        Assert.False(LinearizabilityChecker.Check([Put("a", 0, Never), Get("a", 10, 20), Get(null, 30, 40)]).Linearizable);
        // …and it can't take effect before it was invoked.
        Assert.False(LinearizabilityChecker.Check([Get("a", 0, 5), Put("a", 10, Never)]).Linearizable);
    }

    [Fact]
    public void Keys_are_checked_independently()
    {
        var h = new[] { Put("1", 0, 10, key: "a"), Put("2", 0, 10, key: "b"), Get("1", 20, 30, key: "a"), Get("1", 20, 30, key: "b") };
        var result = LinearizabilityChecker.Check(h);
        Assert.False(result.Linearizable);
        Assert.Equal("b", result.FailingKey);
    }

    [Fact]
    public void Large_concurrent_histories_check_quickly()
    {
        // Generate a history from a real sequential register: each op takes effect at a random point
        // inside its own [call, return] window, with 8 overlapping clients.
        var rng = new Random(11);
        var ops = new List<Operation>();
        var effects = new List<(long At, Operation Op)>();
        for (int client = 0; client < 8; client++)
        {
            long t = rng.Next(5);
            for (int i = 0; i < 150; i++)
            {
                long call = t, ret = t + rng.Next(1, 40);
                long at = rng.NextInt64(call, ret + 1);
                var kind = rng.Next(3) switch { 0 => OpKind.Put, 1 => OpKind.Delete, _ => OpKind.Get };
                effects.Add((at * 100 + client, new Operation(_id++, client, kind, "x", kind == OpKind.Put ? $"v{client}-{i}" : null, null, call, ret)));
                t = ret + rng.Next(1, 10);
            }
        }
        string? state = null;
        foreach (var (_, op) in effects.OrderBy(e => e.At))
        {
            if (op.Kind == OpKind.Put) state = op.Input;
            else if (op.Kind == OpKind.Delete) state = null;
            ops.Add(op.Kind == OpKind.Get ? op with { Output = state } : op);
        }

        var watch = System.Diagnostics.Stopwatch.StartNew();
        var result = LinearizabilityChecker.Check(ops);
        Assert.True(result.Linearizable, result.Describe());
        Assert.True(result.Complete);
        Assert.True(watch.Elapsed < TimeSpan.FromSeconds(10), $"took {watch.Elapsed}");
    }
}

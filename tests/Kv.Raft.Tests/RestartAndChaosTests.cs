namespace Kv.Raft.Tests;

public class RestartAndChaosTests
{
    [Fact]
    public void A_restarted_node_remembers_its_term_and_vote()
    {
        var node = new RaftNode(new RaftConfig { Id = 1, Members = [1, 2, 3], PreVote = false });
        node.Step(new RequestVote { From = 2, To = 1, Term = 3, LastLogIndex = 0, LastLogTerm = 0 });
        var hs = node.TakeReady().HardState!.Value;

        var restarted = new RaftNode(new RaftConfig { Id = 1, Members = [1, 2, 3], PreVote = false }, new RaftInitialState(hs, null, [], 0));
        restarted.Step(new RequestVote { From = 3, To = 1, Term = 3, LastLogIndex = 0, LastLogTerm = 0 });
        var reply = Assert.IsType<RequestVoteResponse>(Assert.Single(restarted.TakeReady().Messages));
        Assert.False(reply.Granted); // already voted for 2 in term 3, even across the restart
    }

    [Fact]
    public void The_whole_cluster_can_restart_and_continue()
    {
        var cluster = new TestCluster(3);
        cluster.Commit("one");
        cluster.Commit("two");
        foreach (int id in cluster.Ids) cluster.Crash(id);
        foreach (int id in cluster.Ids) cluster.Restart(id);

        cluster.Commit("three");
        Assert.All(cluster.Ids, id => Assert.Equal(["one", "two", "three"], cluster.Hosts[id].Applied));
    }

    [Fact]
    public void A_restarted_node_does_not_reapply_entries_its_state_machine_already_has()
    {
        var cluster = new TestCluster(3);
        cluster.Commit("x");
        int follower = cluster.Ids.First(id => id != cluster.WaitForLeader());
        cluster.Crash(follower);
        cluster.Restart(follower);
        cluster.Commit("y");
        Assert.Equal(["x", "y"], cluster.Hosts[follower].Applied);
    }

    public static TheoryData<int> MoreSeeds => new(Enumerable.Range(9, 52));

    /// <summary>
    /// Random partitions, crashes, restarts and message loss with proposals throughout. The harness
    /// asserts Election Safety and State Machine Safety on every step; at the end the cluster heals and
    /// every node must converge on the same applied sequence.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(4)]
    [InlineData(5)]
    [InlineData(6)]
    [InlineData(7)]
    [InlineData(8)]
    [MemberData(nameof(MoreSeeds))]
    public void Safety_holds_under_random_faults(int seed) => RunChaos(seed, plain: false);

    /// <summary>Same, with pre-vote and check-quorum off so the core voting rules carry the whole load.</summary>
    [Theory]
    [MemberData(nameof(MoreSeeds))]
    public void Safety_holds_under_random_faults_without_prevote_or_check_quorum(int seed) => RunChaos(seed, plain: true);

    private static void RunChaos(int seed, bool plain)
    {
        var rng = new Random(seed);
        var cluster = new TestCluster(5, plain ? c => c with { PreVote = false, CheckQuorum = false } : null, seed);
        cluster.Drop = _ => rng.NextDouble() < 0.05;
        int proposed = 0;

        for (int step = 0; step < 1_500; step++)
        {
            int roll = rng.Next(100);
            if (roll < 30 && cluster.LeaderId() is int leader)
            {
                cluster.Propose(leader, $"s{seed}-{proposed++}");
            }
            else if (roll < 33)
            {
                cluster.Heal();
                var shuffled = cluster.Ids.OrderBy(_ => rng.Next()).ToArray();
                int split = rng.Next(1, 3);
                cluster.Partition(shuffled[..split], shuffled[split..]);
            }
            else if (roll < 36)
            {
                cluster.Heal();
            }
            else if (roll < 38 && cluster.Down.Count < 2)
            {
                cluster.Crash(cluster.Ids[rng.Next(cluster.Ids.Length)]);
            }
            else if (roll < 41 && cluster.Down.Count > 0)
            {
                cluster.Restart(cluster.Down.First());
            }
            cluster.Tick();
        }

        cluster.Drop = null;
        cluster.Heal();
        foreach (int id in cluster.Down.ToList()) cluster.Restart(id);
        cluster.Commit("final");
        cluster.WaitForConvergence();

        var reference = cluster.Hosts[1].Applied;
        Assert.Equal("final", reference[^1]);
        Assert.All(cluster.Ids, id => Assert.Equal(reference, cluster.Hosts[id].Applied));
        Assert.True(reference.Count > 50, $"only {reference.Count} commands committed; the scenario is too hostile to be useful");
    }
}

using System.Text;

namespace Kv.Raft.Tests;

public class ReplicationTests
{
    [Fact]
    public void Commands_are_applied_on_every_node_in_the_same_order()
    {
        var cluster = new TestCluster(5);
        int leader = cluster.WaitForLeader();
        for (int i = 0; i < 100; i++) cluster.Propose(leader, $"cmd-{i}");
        cluster.Tick(10);

        var expected = Enumerable.Range(0, 100).Select(i => $"cmd-{i}").ToList();
        Assert.All(cluster.Ids, id => Assert.Equal(expected, cluster.Hosts[id].Applied));
    }

    [Fact]
    public void Followers_reject_proposals_and_point_at_the_leader()
    {
        var cluster = new TestCluster(3);
        int leader = cluster.WaitForLeader();
        int follower = cluster.Ids.First(id => id != leader);
        var result = cluster[follower].Propose([1]);
        Assert.Equal(leader, Assert.IsType<ProposeResult.NotLeader>(result).LeaderId);
    }

    [Fact]
    public void An_entry_on_a_minority_is_never_committed()
    {
        var cluster = new TestCluster(5);
        int leader = cluster.WaitForLeader();
        var followers = cluster.Ids.Where(id => id != leader).ToArray();
        cluster.Partition([leader, followers[0]], followers[1..]);

        cluster.Propose(leader, "lost");
        cluster.Tick(5);
        Assert.All(cluster.Ids, id => Assert.Empty(cluster.Hosts[id].Applied));
    }

    [Fact]
    public void Uncommitted_entries_of_a_deposed_leader_are_overwritten()
    {
        var cluster = new TestCluster(5);
        cluster.Commit("base");
        int old = cluster.WaitForLeader();
        cluster.Isolate(old);
        cluster.Propose(old, "orphan-1");
        cluster.Propose(old, "orphan-2"); // in old leader's log only
        cluster.Tick(30);

        int next = cluster.WaitForLeader();
        Assert.NotEqual(old, next);
        cluster.Commit("winner");

        cluster.Heal();
        cluster.Tick(30);
        Assert.Equal(next, cluster.LeaderId());
        Assert.All(cluster.Ids, id => Assert.Equal(["base", "winner"], cluster.Hosts[id].Applied));
        Assert.DoesNotContain(cluster.Hosts[old].Log, e => Encoding.UTF8.GetString(e.Data).StartsWith("orphan"));
    }

    [Fact]
    public void A_follower_that_missed_many_entries_catches_up_after_healing()
    {
        var cluster = new TestCluster(3);
        int leader = cluster.WaitForLeader();
        int lagging = cluster.Ids.First(id => id != leader);
        cluster.Isolate(lagging);
        for (int i = 0; i < 500; i++) cluster.Propose(leader, $"c{i}");
        cluster.Tick(3);
        Assert.Empty(cluster.Hosts[lagging].Applied);

        cluster.Heal();
        cluster.Tick(30);
        Assert.Equal(500, cluster.Hosts[lagging].Applied.Count);
    }

    [Fact]
    public void Divergent_follower_logs_are_repaired_with_few_round_trips()
    {
        // The follower holds 200 uncommitted entries from an old term; conflict hints let the leader
        // skip the whole term at once instead of backing up one entry per round trip.
        var cluster = new TestCluster(3);
        cluster.Commit("base");
        int old = cluster.WaitForLeader();
        cluster.Isolate(old);
        for (int i = 0; i < 200; i++) cluster.Propose(old, $"stale-{i}");
        cluster.Tick(30);
        int next = cluster.WaitForLeader();
        cluster.Commit("fresh");

        long before = cluster.MessagesDelivered;
        cluster.Heal();
        cluster.Tick(15);
        Assert.Equal(["base", "fresh"], cluster.Hosts[old].Applied);
        Assert.True(cluster.MessagesDelivered - before < 150, $"repair took {cluster.MessagesDelivered - before} messages");
        Assert.Equal(next, cluster.LeaderId());
    }

    [Fact]
    public void A_leader_only_commits_entries_from_its_own_term_by_counting_replicas()
    {
        // Raft paper Figure 8 / §5.4.2: index 2 (term 2) sits on a majority, but the term-3 leader must
        // not commit it until an entry from term 3 is also on a majority.
        var log = new List<LogEntry> { new(1, 1, EntryKind.Command, [1]), new(2, 2, EntryKind.Command, [2]) };
        var node = new RaftNode(
            new RaftConfig { Id = 1, Members = [1, 2, 3], PreVote = false, CheckQuorum = false },
            new RaftInitialState(new HardState(2, 0, 0), null, log, 0));

        while (node.Role != Role.Candidate) node.Tick();
        node.TakeReady();
        node.Step(new RequestVoteResponse { From = 2, To = 1, Term = 3, Granted = true });
        Assert.Equal(Role.Leader, node.Role);
        Assert.Equal(3, node.LastIndex); // the no-op

        node.Step(new AppendEntriesResponse { From = 2, To = 1, Term = 3, Success = true, MatchIndex = 2 });
        node.Step(new AppendEntriesResponse { From = 3, To = 1, Term = 3, Success = true, MatchIndex = 2 });
        Assert.Equal(0, node.CommitIndex);

        node.Step(new AppendEntriesResponse { From = 2, To = 1, Term = 3, Success = true, MatchIndex = 3 });
        Assert.Equal(3, node.CommitIndex); // commits 1..3 together
    }

    [Fact]
    public void A_delayed_append_never_moves_the_commit_index_backwards()
    {
        // Regression found by the simulator: a stale append (short entry list, high leaderCommit)
        // arriving after a newer one made min(leaderCommit, lastNew) drop below the commit index,
        // and the host was handed already-applied entries again.
        var node = new RaftNode(new RaftConfig { Id = 2, Members = [1, 2, 3] });
        LogEntry E(long i) => new(i, 1, EntryKind.Command, [(byte)i]);
        node.Step(new AppendEntries { From = 1, To = 2, Term = 1, PrevLogIndex = 0, PrevLogTerm = 0, Entries = [E(1), E(2), E(3), E(4)], LeaderCommit = 4 });
        Assert.Equal([1L, 2, 3, 4], node.TakeReady().CommittedEntries.Select(e => e.Index));

        node.Step(new AppendEntries { From = 1, To = 2, Term = 1, PrevLogIndex = 0, PrevLogTerm = 0, Entries = [E(1), E(2)], LeaderCommit = 6 });
        Assert.Equal(4, node.CommitIndex);
        node.Step(new AppendEntries { From = 1, To = 2, Term = 1, PrevLogIndex = 4, PrevLogTerm = 1, Entries = [E(5)], LeaderCommit = 6 });
        Assert.Equal([5L], node.TakeReady().CommittedEntries.Select(e => e.Index)); // nothing re-delivered
    }

    [Fact]
    public void Duplicate_and_reordered_appends_do_not_corrupt_the_log()
    {
        var node = new RaftNode(new RaftConfig { Id = 2, Members = [1, 2, 3] });
        LogEntry E(long i) => new(i, 1, EntryKind.Command, [(byte)i]);
        AppendEntries Append(long prev, params long[] idx) => new()
        {
            From = 1, To = 2, Term = 1, PrevLogIndex = prev, PrevLogTerm = prev == 0 ? 0 : 1,
            Entries = idx.Select(E).ToList(), LeaderCommit = 0,
        };

        node.Step(Append(0, 1, 2, 3));
        node.Step(Append(3, 4, 5));
        node.Step(Append(0, 1, 2)); // stale duplicate arriving late must not truncate 3..5
        node.Step(Append(1, 2, 3));
        Assert.Equal(5, node.LastIndex);
    }
}

namespace Kv.Raft.Tests;

public class ElectionTests
{
    private static RaftConfig Plain(RaftConfig c) => c with { PreVote = false, CheckQuorum = false };

    [Fact]
    public void A_single_node_elects_itself_and_commits()
    {
        var cluster = new TestCluster(1);
        int leader = cluster.WaitForLeader();
        Assert.Equal(1, leader);
        cluster.Commit("x");
        Assert.Equal(["x"], cluster.Hosts[1].Applied);
    }

    [Theory]
    [InlineData(3)]
    [InlineData(5)]
    public void A_cluster_elects_exactly_one_leader_that_everyone_follows(int size)
    {
        var cluster = new TestCluster(size);
        int leader = cluster.WaitForLeader();
        cluster.Tick(20);
        Assert.Equal(leader, cluster.LeaderId());
        Assert.All(cluster.Ids, id => Assert.Equal(leader, cluster[id].LeaderId));
        Assert.All(cluster.Ids, id => Assert.Equal(cluster[leader].Term, cluster[id].Term));
        Assert.Single(cluster.Ids, id => cluster[id].Role == Role.Leader);
    }

    [Fact]
    public void Election_timeouts_are_randomized_but_deterministic_per_seed()
    {
        int First(int seed)
        {
            var c = new TestCluster(5, seed: seed);
            return c.WaitForLeader();
        }
        Assert.Equal(First(7), First(7));
        Assert.True(Enumerable.Range(1, 20).Select(First).Distinct().Count() > 1, "different seeds should elect different leaders");
    }

    [Fact]
    public void A_new_leader_is_elected_after_the_leader_crashes_and_keeps_committed_entries()
    {
        var cluster = new TestCluster(3);
        cluster.Commit("a");
        int old = cluster.WaitForLeader();
        long oldTerm = cluster[old].Term;

        cluster.Crash(old);
        int next = cluster.WaitForLeader();
        Assert.NotEqual(old, next);
        Assert.True(cluster[next].Term > oldTerm);

        cluster.Commit("b");
        cluster.Restart(old);
        cluster.Tick(30);
        Assert.All(cluster.Ids, id => Assert.Equal(["a", "b"], cluster.Hosts[id].Applied));
    }

    [Fact]
    public void A_node_with_a_stale_log_cannot_become_leader()
    {
        var cluster = new TestCluster(3);
        cluster.Commit("a");
        int leader = cluster.WaitForLeader();
        int lagging = cluster.Ids.First(id => id != leader);
        cluster.Isolate(lagging);
        cluster.Commit("b"); // committed on the other two only

        cluster.Crash(leader);
        cluster.Heal();
        int next = cluster.WaitForLeader();
        Assert.NotEqual(lagging, next); // its log lacks "b", so the third node never votes for it (§5.4.1)
        cluster.Tick(20);
        Assert.Equal(["a", "b"], cluster.Hosts[lagging].Applied);
    }

    [Fact]
    public void A_node_grants_at_most_one_vote_per_term()
    {
        var node = new RaftNode(Plain(new RaftConfig { Id = 1, Members = [1, 2, 3] }));
        node.Step(new RequestVote { From = 2, To = 1, Term = 1, LastLogIndex = 0, LastLogTerm = 0 });
        node.Step(new RequestVote { From = 3, To = 1, Term = 1, LastLogIndex = 0, LastLogTerm = 0 });
        node.Step(new RequestVote { From = 2, To = 1, Term = 1, LastLogIndex = 0, LastLogTerm = 0 }); // retry: same answer

        var replies = node.TakeReady().Messages.Cast<RequestVoteResponse>().ToList();
        Assert.Equal([true, false, true], replies.Select(r => r.Granted));
        Assert.Equal(2, node.VotedFor);
    }

    [Theory]
    [InlineData(2, 5, false)] // older last term
    [InlineData(3, 2, false)] // same last term, shorter log
    [InlineData(3, 3, true)]  // identical
    [InlineData(4, 1, true)]  // newer last term wins even with a shorter log
    public void Votes_go_only_to_candidates_whose_log_is_at_least_as_up_to_date(long lastTerm, long lastIndex, bool granted)
    {
        var log = new List<LogEntry> { new(1, 1, EntryKind.Command, []), new(2, 2, EntryKind.Command, []), new(3, 3, EntryKind.Command, []) };
        var node = new RaftNode(Plain(new RaftConfig { Id = 1, Members = [1, 2, 3] }), new RaftInitialState(new HardState(3, 0, 0), null, log, 0));
        node.Step(new RequestVote { From = 2, To = 1, Term = 5, LastLogIndex = lastIndex, LastLogTerm = lastTerm });
        var reply = Assert.IsType<RequestVoteResponse>(Assert.Single(node.TakeReady().Messages));
        Assert.Equal(granted, reply.Granted);
    }

    [Fact]
    public void A_vote_must_be_durable_before_the_reply_is_sent()
    {
        var node = new RaftNode(Plain(new RaftConfig { Id = 1, Members = [1, 2, 3] }));
        node.Step(new RequestVote { From = 2, To = 1, Term = 4, LastLogIndex = 0, LastLogTerm = 0 });
        var ready = node.TakeReady();
        Assert.Equal(new HardState(4, 2, 0), ready.HardState); // persisted in the same Ready as the reply
        Assert.Single(ready.Messages);
    }

    [Fact]
    public void Messages_from_an_older_term_are_rejected_with_the_current_term()
    {
        var node = new RaftNode(Plain(new RaftConfig { Id = 1, Members = [1, 2, 3] }));
        node.Step(new AppendEntries { From = 2, To = 1, Term = 5, PrevLogIndex = 0, PrevLogTerm = 0, Entries = [], LeaderCommit = 0 });
        node.TakeReady();

        node.Step(new AppendEntries { From = 3, To = 1, Term = 3, PrevLogIndex = 0, PrevLogTerm = 0, Entries = [], LeaderCommit = 0 });
        var reply = Assert.IsType<AppendEntriesResponse>(Assert.Single(node.TakeReady().Messages));
        Assert.False(reply.Success);
        Assert.Equal(5, reply.Term);
        Assert.Equal(2, node.LeaderId);
    }

    [Fact]
    public void A_leader_steps_down_when_it_sees_a_higher_term()
    {
        var cluster = new TestCluster(3, Plain);
        int leader = cluster.WaitForLeader();
        int other = cluster.Ids.First(id => id != leader);
        long term = cluster[leader].Term;

        cluster[leader].Step(new AppendEntriesResponse { From = other, To = leader, Term = term + 3, Success = false });
        Assert.Equal(Role.Follower, cluster[leader].Role);
        Assert.Equal(term + 3, cluster[leader].Term);
    }

    [Fact]
    public void With_prevote_a_partitioned_node_rejoins_without_disrupting_the_leader()
    {
        var cluster = new TestCluster(3);
        int leader = cluster.WaitForLeader();
        long term = cluster[leader].Term;
        int loner = cluster.Ids.First(id => id != leader);

        cluster.Isolate(loner);
        cluster.Tick(200); // the loner keeps failing pre-votes and never bumps its term
        Assert.Equal(term, cluster[loner].Term);

        cluster.Heal();
        cluster.Tick(20);
        Assert.Equal(leader, cluster.LeaderId());
        Assert.Equal(term, cluster[leader].Term);
    }

    [Fact]
    public void Without_prevote_the_same_partition_forces_a_needless_election()
    {
        var cluster = new TestCluster(3, Plain);
        int leader = cluster.WaitForLeader();
        long term = cluster[leader].Term;
        int loner = cluster.Ids.First(id => id != leader);

        cluster.Isolate(loner);
        cluster.Tick(200);
        Assert.True(cluster[loner].Term > term + 3); // it kept campaigning, inflating its term

        cluster.Heal();
        cluster.Tick(30);
        int next = cluster.WaitForLeader();
        Assert.True(cluster[next].Term > term); // the healthy leader was deposed
    }

    [Fact]
    public void With_check_quorum_an_isolated_leader_steps_down_and_the_majority_moves_on()
    {
        var cluster = new TestCluster(5);
        int leader = cluster.WaitForLeader();
        cluster.Isolate(leader);

        cluster.Tick(25); // two election timeouts
        Assert.NotEqual(Role.Leader, cluster[leader].Role);
        int next = cluster.WaitForLeader();
        Assert.NotEqual(leader, next);
    }
}

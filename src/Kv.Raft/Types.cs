namespace Kv.Raft;

public enum Role
{
    Follower,
    /// <summary>Pre-vote phase (Raft thesis §9.6): checks it could win before bumping the term.</summary>
    PreCandidate,
    Candidate,
    Leader,
}

public enum EntryKind : byte
{
    Command = 0,
    /// <summary>Appended by every new leader so it can commit (and serve reads) in its own term.</summary>
    NoOp = 1,
}

public sealed record LogEntry(long Index, long Term, EntryKind Kind, byte[] Data)
{
    public static LogEntry NoOp(long index, long term) => new(index, term, EntryKind.NoOp, []);
}

/// <summary>State that must be on disk before the node's messages are sent (Raft paper, Figure 2).</summary>
public readonly record struct HardState(long Term, int VotedFor, long Commit);

/// <summary>A state-machine snapshot covering every entry up to and including <see cref="Index"/>.</summary>
public sealed record Snapshot(long Index, long Term, byte[] Data);

/// <summary>Everything a restarting node recovered from disk.</summary>
public sealed record RaftInitialState(
    HardState HardState,
    Snapshot? Snapshot,
    IReadOnlyList<LogEntry> Entries,
    long AppliedIndex);

/// <summary>A linearizable read may be served once the state machine has applied <see cref="Index"/>.</summary>
public readonly record struct ReadState(long RequestId, long Index);

public abstract record ProposeResult
{
    public sealed record Accepted(long Index, long Term) : ProposeResult;

    /// <summary><see cref="LeaderId"/> is 0 when no leader is known.</summary>
    public sealed record NotLeader(int LeaderId) : ProposeResult;
}

public sealed record RaftConfig
{
    /// <summary>This node's id (ids are positive; 0 means "none").</summary>
    public required int Id { get; init; }

    /// <summary>All cluster members, including this node.</summary>
    public required IReadOnlyList<int> Members { get; init; }

    /// <summary>Followers start an election after ElectionTicks..2*ElectionTicks ticks without a leader.</summary>
    public int ElectionTicks { get; init; } = 10;

    public int HeartbeatTicks { get; init; } = 1;

    public bool PreVote { get; init; } = true;

    /// <summary>The leader steps down if it hasn't heard from a quorum within an election timeout.</summary>
    public bool CheckQuorum { get; init; } = true;

    public int MaxEntriesPerMessage { get; init; } = 64;

    public int SnapshotChunkBytes { get; init; } = 512 * 1024;

    /// <summary>Seed for election timeout jitter; the only randomness in the node.</summary>
    public int RandomSeed { get; init; }

    internal void Validate()
    {
        if (Id <= 0) throw new ArgumentException("Node ids must be positive.");
        if (!Members.Contains(Id)) throw new ArgumentException("Members must include this node.");
        if (Members.Distinct().Count() != Members.Count || Members.Any(m => m <= 0)) throw new ArgumentException("Member ids must be distinct and positive.");
        ArgumentOutOfRangeException.ThrowIfLessThan(HeartbeatTicks, 1);
        if (ElectionTicks <= HeartbeatTicks) throw new ArgumentException("ElectionTicks must exceed HeartbeatTicks.");
        ArgumentOutOfRangeException.ThrowIfLessThan(MaxEntriesPerMessage, 1);
        ArgumentOutOfRangeException.ThrowIfLessThan(SnapshotChunkBytes, 1);
    }
}

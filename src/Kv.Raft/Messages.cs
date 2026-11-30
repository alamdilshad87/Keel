namespace Kv.Raft;

/// <summary>Base of every message nodes exchange. Delivery may drop, duplicate, delay or reorder them.</summary>
public abstract record RaftMessage
{
    public required int From { get; init; }
    public required int To { get; init; }
    public required long Term { get; init; }
}

public sealed record RequestVote : RaftMessage
{
    public required long LastLogIndex { get; init; }
    public required long LastLogTerm { get; init; }

    /// <summary>A pre-vote asks "would you vote for me at Term?" without anyone changing term.</summary>
    public bool PreVote { get; init; }
}

public sealed record RequestVoteResponse : RaftMessage
{
    public required bool Granted { get; init; }
    public bool PreVote { get; init; }
}

/// <summary>Replicates entries; with no entries it is a heartbeat.</summary>
public sealed record AppendEntries : RaftMessage
{
    public required long PrevLogIndex { get; init; }
    public required long PrevLogTerm { get; init; }
    public required IReadOnlyList<LogEntry> Entries { get; init; }
    public required long LeaderCommit { get; init; }

    /// <summary>Leader's ReadIndex round; echoed back so the leader can confirm it still leads.</summary>
    public long ReadSeq { get; init; }
}

public sealed record AppendEntriesResponse : RaftMessage
{
    public required bool Success { get; init; }

    /// <summary>On success, the follower's log matches the leader's up to here.</summary>
    public long MatchIndex { get; init; }

    /// <summary>On rejection, where the leader should retry from (fast log backtracking).</summary>
    public long ConflictIndex { get; init; }

    public long ReadSeq { get; init; }
}

/// <summary>One chunk of a snapshot (Raft paper §7). Chunks are sent in order; <see cref="Done"/> marks the last.</summary>
public sealed record InstallSnapshot : RaftMessage
{
    public required long LastIncludedIndex { get; init; }
    public required long LastIncludedTerm { get; init; }
    public required long Offset { get; init; }
    public required byte[] Data { get; init; }
    public required bool Done { get; init; }
}

public sealed record InstallSnapshotResponse : RaftMessage
{
    public required long LastIncludedIndex { get; init; }

    /// <summary>Byte offset the follower expects next (lets the leader resume after a lost chunk).</summary>
    public required long NextOffset { get; init; }

    public required bool Done { get; init; }
}

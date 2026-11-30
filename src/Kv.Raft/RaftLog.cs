namespace Kv.Raft;

/// <summary>
/// In-memory view of the replicated log. Entries up to <see cref="SnapshotIndex"/> have been compacted
/// into a snapshot; only their last index and term are kept (index 0 / term 0 is the empty-log sentinel).
/// </summary>
internal sealed class RaftLog
{
    private readonly List<LogEntry> _entries = [];

    public long SnapshotIndex { get; private set; }
    public long SnapshotTerm { get; private set; }

    public RaftLog(long snapshotIndex = 0, long snapshotTerm = 0)
    {
        SnapshotIndex = snapshotIndex;
        SnapshotTerm = snapshotTerm;
    }

    public long FirstIndex => SnapshotIndex + 1;
    public long LastIndex => SnapshotIndex + _entries.Count;
    public long LastTerm => _entries.Count > 0 ? _entries[^1].Term : SnapshotTerm;

    /// <summary>Term of the entry at <paramref name="index"/>, or null if it is compacted away or beyond the end.</summary>
    public long? TermAt(long index)
    {
        if (index == SnapshotIndex) return SnapshotTerm;
        if (index < SnapshotIndex || index > LastIndex) return null;
        return _entries[Offset(index)].Term;
    }

    public LogEntry Get(long index)
    {
        if (index <= SnapshotIndex || index > LastIndex) throw new ArgumentOutOfRangeException(nameof(index), index, $"log holds {FirstIndex}..{LastIndex}");
        return _entries[Offset(index)];
    }

    /// <summary>Entries in [from, toInclusive], at most <paramref name="maxCount"/>.</summary>
    public IReadOnlyList<LogEntry> Slice(long from, long toInclusive, int maxCount = int.MaxValue)
    {
        if (from <= SnapshotIndex) throw new ArgumentOutOfRangeException(nameof(from), from, "already compacted");
        toInclusive = Math.Min(toInclusive, LastIndex);
        if (from > toInclusive) return [];
        int count = (int)Math.Min(toInclusive - from + 1, maxCount);
        return _entries.GetRange(Offset(from), count);
    }

    public void Append(LogEntry entry)
    {
        if (entry.Index != LastIndex + 1) throw new InvalidOperationException($"log gap: appending {entry.Index} after {LastIndex}");
        if (entry.Term < LastTerm) throw new InvalidOperationException("log terms must not decrease");
        _entries.Add(entry);
    }

    /// <summary>Removes <paramref name="index"/> and everything after it.</summary>
    public void TruncateFrom(long index)
    {
        if (index <= SnapshotIndex) throw new InvalidOperationException("cannot truncate into the snapshot");
        if (index > LastIndex) return;
        _entries.RemoveRange(Offset(index), (int)(LastIndex - index + 1));
    }

    /// <summary>Discards entries up to <paramref name="index"/>, which is now covered by a snapshot. Later entries stay.</summary>
    public void CompactTo(long index, long term)
    {
        if (index <= SnapshotIndex) return;
        if (index > LastIndex) throw new InvalidOperationException("use ResetTo to move past the end of the log");
        _entries.RemoveRange(0, Offset(index) + 1);
        SnapshotIndex = index;
        SnapshotTerm = term;
    }

    /// <summary>Replaces the whole log with a snapshot position (snapshot install with no matching entry).</summary>
    public void ResetTo(long index, long term)
    {
        _entries.Clear();
        SnapshotIndex = index;
        SnapshotTerm = term;
    }

    /// <summary>First index of the run of entries with the same term as <paramref name="index"/> (conflict hint).</summary>
    public long FirstIndexOfTermAt(long index)
    {
        long term = TermAt(index) ?? throw new ArgumentOutOfRangeException(nameof(index));
        while (index - 1 > SnapshotIndex && TermAt(index - 1) == term) index--;
        return index;
    }

    private int Offset(long index) => (int)(index - SnapshotIndex - 1);
}

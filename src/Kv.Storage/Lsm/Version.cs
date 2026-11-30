using Kv.Storage.SSTable;

namespace Kv.Storage.Lsm;

/// <summary>
/// An immutable snapshot of the on-disk table set. Readers pin a version (reference count) for the
/// duration of a lookup or scan, so compaction can swap in a new version and retire old tables
/// without pulling files out from under them.
/// </summary>
internal sealed class Version
{
    private int _refs = 1;

    /// <summary>Level 0: flushed memtables, possibly overlapping. Newest first.</summary>
    public IReadOnlyList<SSTableReader> Level0 { get; }

    /// <summary>Level 1: non-overlapping tables sorted by key range.</summary>
    public IReadOnlyList<SSTableReader> Level1 { get; }

    public Version(IReadOnlyList<SSTableReader> level0, IReadOnlyList<SSTableReader> level1)
    {
        Level0 = level0;
        Level1 = level1;
        foreach (var t in level0) t.AddRef();
        foreach (var t in level1) t.AddRef();
    }

    public IEnumerable<SSTableReader> AllTables => Level0.Concat(Level1);

    public void AddRef() => Interlocked.Increment(ref _refs);

    public void Release()
    {
        if (Interlocked.Decrement(ref _refs) != 0) return;
        foreach (var t in Level0) t.Release();
        foreach (var t in Level1) t.Release();
    }

    /// <summary>The single L1 table whose range can contain <paramref name="key"/>, or null.</summary>
    public SSTableReader? FindLevel1(ReadOnlySpan<byte> key)
    {
        int lo = 0, hi = Level1.Count - 1;
        while (lo <= hi)
        {
            int mid = (lo + hi) >>> 1;
            var t = Level1[mid];
            if (key.SequenceCompareTo(t.SmallestKey) < 0) hi = mid - 1;
            else if (key.SequenceCompareTo(t.LargestKey) > 0) lo = mid + 1;
            else return t;
        }
        return null;
    }

    /// <summary>Entries of all L1 tables in key order (they don't overlap, so concatenation is sorted).</summary>
    public IEnumerable<KvEntry> ScanLevel1(byte[]? start)
    {
        foreach (var t in Level1)
        {
            if (start is not null && t.LargestKey.AsSpan().SequenceCompareTo(start) < 0) continue;
            foreach (var e in t.Scan(start)) yield return e;
        }
    }
}

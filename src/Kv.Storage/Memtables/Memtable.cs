namespace Kv.Storage.Memtables;

internal enum LookupResult { NotFound, Found, Deleted }

/// <summary>
/// Sorted in-memory write buffer backed by a skip list. One writer at a time (the store's write
/// lock guarantees that), any number of concurrent readers without locks: new nodes are fully
/// built before being published with a volatile write, and value replacement is a single
/// reference swap.
/// </summary>
internal sealed class Memtable
{
    private const int MaxHeight = 12;
    private const int PerNodeOverhead = 48;

    /// <summary>Marker for a delete. Compared by reference, so a real empty value is never confused with it.</summary>
    private static readonly byte[] Tombstone = new byte[0];

    private sealed class Node(byte[] key, byte[] value, int height)
    {
        public readonly byte[] Key = key;
        public byte[] Value = value;
        public readonly Node?[] Next = new Node?[height];
    }

    private readonly Node _head = new([], Tombstone, MaxHeight);
    private readonly Random _random;
    private int _height = 1;
    private long _approximateBytes;
    private int _count;

    public Memtable(int seed = 0x5EED) => _random = new Random(seed);

    public long ApproximateBytes => Interlocked.Read(ref _approximateBytes);

    public int Count => Volatile.Read(ref _count);

    public bool IsEmpty => Count == 0;

    public void Apply(WriteBatch batch)
    {
        foreach (var (key, value) in batch.Operations) Set(key, value);
    }

    /// <summary>Inserts or replaces a key. A null value records a delete (tombstone). Single writer only.</summary>
    public void Set(byte[] key, byte[]? value)
    {
        byte[] stored = value ?? Tombstone;
        Span<Node?> prev = new Node?[MaxHeight];
        Node? existing = FindGreaterOrEqual(key, prev);
        if (existing is not null && KeyEquals(existing.Key, key))
        {
            long delta = stored.Length - existing.Value.Length;
            Volatile.Write(ref existing.Value, stored);
            Interlocked.Add(ref _approximateBytes, delta);
            return;
        }

        int height = RandomHeight();
        int current = Volatile.Read(ref _height);
        if (height > current)
        {
            for (int i = current; i < height; i++) prev[i] = _head;
            Volatile.Write(ref _height, height);
        }

        var node = new Node(key, stored, height);
        for (int i = 0; i < height; i++)
        {
            node.Next[i] = Volatile.Read(ref prev[i]!.Next[i]);
            Volatile.Write(ref prev[i]!.Next[i], node); // publish only after the node is fully linked below
        }

        Interlocked.Add(ref _approximateBytes, key.Length + stored.Length + PerNodeOverhead);
        Interlocked.Increment(ref _count);
    }

    public LookupResult Get(ReadOnlySpan<byte> key, out byte[]? value)
    {
        Node? node = FindGreaterOrEqual(key, default);
        if (node is not null && node.Key.AsSpan().SequenceEqual(key))
        {
            byte[] v = Volatile.Read(ref node.Value);
            if (ReferenceEquals(v, Tombstone))
            {
                value = null;
                return LookupResult.Deleted;
            }
            value = v;
            return LookupResult.Found;
        }
        value = null;
        return LookupResult.NotFound;
    }

    /// <summary>All entries (tombstones as null values) in key order starting at <paramref name="start"/>.</summary>
    public IEnumerable<KvEntry> Scan(byte[]? start = null)
    {
        Node? node = start is null ? Volatile.Read(ref _head.Next[0]) : FindGreaterOrEqual(start, default);
        while (node is not null)
        {
            byte[] v = Volatile.Read(ref node.Value);
            yield return new KvEntry(node.Key, ReferenceEquals(v, Tombstone) ? null : v);
            node = Volatile.Read(ref node.Next[0]);
        }
    }

    private Node? FindGreaterOrEqual(ReadOnlySpan<byte> key, Span<Node?> prev)
    {
        Node x = _head;
        for (int level = Volatile.Read(ref _height) - 1; level >= 0; level--)
        {
            while (true)
            {
                Node? next = Volatile.Read(ref x.Next[level]);
                if (next is not null && next.Key.AsSpan().SequenceCompareTo(key) < 0)
                {
                    x = next;
                    continue;
                }
                if (!prev.IsEmpty) prev[level] = x;
                if (level == 0) return next;
                break;
            }
        }
        return null; // unreachable: level 0 always returns
    }

    private int RandomHeight()
    {
        int height = 1;
        while (height < MaxHeight && _random.Next(4) == 0) height++; // p = 1/4, as in LevelDB
        return height;
    }

    private static bool KeyEquals(byte[] a, byte[] b) => a.AsSpan().SequenceEqual(b);
}

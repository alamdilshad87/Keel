namespace Kv.Storage.Lsm;

/// <summary>
/// K-way merge of sorted sources. Sources are given newest first; when several hold the same key,
/// the newest one wins and the older versions are skipped.
/// </summary>
internal static class MergingIterator
{
    private sealed class HeadComparer : IComparer<(byte[] Key, int Source)>
    {
        public static readonly HeadComparer Instance = new();

        public int Compare((byte[] Key, int Source) x, (byte[] Key, int Source) y)
        {
            int c = x.Key.AsSpan().SequenceCompareTo(y.Key);
            return c != 0 ? c : x.Source.CompareTo(y.Source);
        }
    }

    /// <param name="sources">Sorted entry streams, index 0 = newest.</param>
    /// <param name="dropTombstones">Skip deletes in the output (scans, and compaction into the bottom level).</param>
    public static IEnumerable<KvEntry> Merge(IReadOnlyList<IEnumerable<KvEntry>> sources, bool dropTombstones)
    {
        var enumerators = new IEnumerator<KvEntry>[sources.Count];
        var heap = new PriorityQueue<int, (byte[] Key, int Source)>(HeadComparer.Instance);
        try
        {
            for (int i = 0; i < sources.Count; i++)
            {
                enumerators[i] = sources[i].GetEnumerator();
                if (enumerators[i].MoveNext()) heap.Enqueue(i, (enumerators[i].Current.Key, i));
            }

            while (heap.TryDequeue(out int source, out var head))
            {
                KvEntry winner = enumerators[source].Current;
                Advance(source);

                // Same key in older sources: shadowed, skip.
                while (heap.TryPeek(out int other, out var otherHead) && otherHead.Key.AsSpan().SequenceEqual(head.Key))
                {
                    heap.Dequeue();
                    Advance(other);
                }

                if (dropTombstones && winner.IsTombstone) continue;
                yield return winner;
            }
        }
        finally
        {
            foreach (var e in enumerators) e?.Dispose();
        }

        void Advance(int i)
        {
            if (enumerators[i].MoveNext()) heap.Enqueue(i, (enumerators[i].Current.Key, i));
        }
    }
}

using Kv.Storage.Memtables;

namespace Kv.Storage.Tests;

public class MemtableTests
{
    [Fact]
    public void Iterates_in_key_order_with_latest_values_and_tombstones()
    {
        var mem = new Memtable();
        var rng = new Random(1);
        var model = new SortedDictionary<byte[], byte[]?>(KeyComparer.Instance);
        for (int i = 0; i < 5_000; i++)
        {
            byte[] key = Bytes.Of($"k{rng.Next(1_000):D4}");
            byte[]? value = rng.Next(5) == 0 ? null : Bytes.Of($"v{i}");
            mem.Set(key, value);
            model[key] = value;
        }

        var entries = mem.Scan().ToList();
        Assert.Equal(model.Count, entries.Count);
        Assert.Equal(model.Count, mem.Count);
        int index = 0;
        foreach (var (k, v) in model)
        {
            Assert.Equal(k, entries[index].Key);
            Assert.Equal(v, entries[index].Value);
            index++;
        }
    }

    [Fact]
    public void Get_distinguishes_missing_deleted_and_empty_values()
    {
        var mem = new Memtable();
        mem.Set(Bytes.Of("empty"), []);
        mem.Set(Bytes.Of("gone"), Bytes.Of("x"));
        mem.Set(Bytes.Of("gone"), null);

        Assert.Equal(LookupResult.Found, mem.Get(Bytes.Of("empty"), out var v));
        Assert.Empty(v!);
        Assert.Equal(LookupResult.Deleted, mem.Get(Bytes.Of("gone"), out _));
        Assert.Equal(LookupResult.NotFound, mem.Get(Bytes.Of("never"), out _));
    }

    [Fact]
    public void Scan_from_start_key_skips_smaller_keys()
    {
        var mem = new Memtable();
        foreach (var k in new[] { "a", "c", "e", "g" }) mem.Set(Bytes.Of(k), Bytes.Of(k));
        Assert.Equal(["e", "g"], mem.Scan(Bytes.Of("d")).Select(e => Bytes.Str(e.Key)));
    }

    [Fact]
    public async Task Concurrent_readers_never_see_a_broken_list_while_one_thread_writes()
    {
        var mem = new Memtable();
        const int total = 20_000;
        using var cts = new CancellationTokenSource();

        var writer = Task.Run(() =>
        {
            for (int i = 0; i < total; i++) mem.Set(Bytes.Of($"k{(i * 7919) % total:D6}"), Bytes.Of(i.ToString()));
        });

        var readers = Enumerable.Range(0, 4).Select(_ => Task.Run(() =>
        {
            while (!writer.IsCompleted)
            {
                byte[]? previous = null;
                foreach (var e in mem.Scan())
                {
                    if (previous is not null) Assert.True(previous.AsSpan().SequenceCompareTo(e.Key) < 0, "scan out of order");
                    previous = e.Key;
                }
            }
        })).ToArray();

        await writer;
        await Task.WhenAll(readers);
        Assert.Equal(total, mem.Scan().Count());
    }
}

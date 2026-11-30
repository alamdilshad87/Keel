using Kv.Storage.Memtables;
using Kv.Storage.SSTable;

namespace Kv.Storage.Tests;

public class SSTableTests : IDisposable
{
    private readonly TempDir _dir = new();

    public void Dispose() => _dir.Dispose();

    private SSTableReader WriteTable(IEnumerable<KvEntry> entries, int blockSize = 512, string name = "000001.sst")
    {
        string path = _dir.File(name);
        using (var writer = new SSTableWriter(path, blockSize, bloomBitsPerKey: 10))
        {
            foreach (var e in entries) writer.Add(e);
            writer.Finish();
        }
        var table = SSTableReader.Open(path, 1);
        table.AddRef();
        return table;
    }

    private static IEnumerable<KvEntry> Entries(int count) =>
        Enumerable.Range(0, count).Select(i =>
            new KvEntry(Bytes.Of($"key-{i:D6}"), i % 10 == 3 ? null : Bytes.Of($"value-{i}-{new string('x', i % 50)}")));

    [Fact]
    public void Point_lookups_find_every_key_and_respect_tombstones()
    {
        var table = WriteTable(Entries(10_000));
        try
        {
            Assert.Equal(10_000, table.EntryCount);
            Assert.Equal("key-000000", Bytes.Str(table.SmallestKey));
            Assert.Equal("key-009999", Bytes.Str(table.LargestKey));
            foreach (var e in Entries(10_000))
            {
                var result = table.Get(e.Key, out var value);
                if (e.IsTombstone)
                {
                    Assert.Equal(LookupResult.Deleted, result);
                }
                else
                {
                    Assert.Equal(LookupResult.Found, result);
                    Assert.Equal(e.Value, value);
                }
            }
            Assert.Equal(LookupResult.NotFound, table.Get(Bytes.Of("key-0050005"), out _));
            Assert.Equal(LookupResult.NotFound, table.Get(Bytes.Of("zzz"), out _));
            Assert.Equal(LookupResult.NotFound, table.Get(Bytes.Of("a"), out _));
        }
        finally
        {
            table.Release();
        }
    }

    [Fact]
    public void Scan_returns_everything_in_order_from_any_start_key()
    {
        var table = WriteTable(Entries(3_000));
        try
        {
            Assert.Equal(Entries(3_000).Select(e => Bytes.Str(e.Key)), table.Scan().Select(e => Bytes.Str(e.Key)));
            var fromMiddle = table.Scan(Bytes.Of("key-001500")).ToList();
            Assert.Equal(1_500, fromMiddle.Count);
            Assert.Equal("key-001500", Bytes.Str(fromMiddle[0].Key));
            Assert.Empty(table.Scan(Bytes.Of("key-999999")));
        }
        finally
        {
            table.Release();
        }
    }

    [Fact]
    public void Bloom_filter_has_no_false_negatives_and_a_low_false_positive_rate()
    {
        var hashes = Enumerable.Range(0, 10_000).Select(i => BloomFilter.Hash(Bytes.Of($"in-{i}"))).ToList();
        var filter = BloomFilter.Decode(BloomFilter.Build(hashes, bitsPerKey: 10));

        Assert.All(Enumerable.Range(0, 10_000), i => Assert.True(filter.MayContain(Bytes.Of($"in-{i}"))));
        int falsePositives = Enumerable.Range(0, 10_000).Count(i => filter.MayContain(Bytes.Of($"out-{i}")));
        Assert.True(falsePositives < 250, $"false-positive rate too high: {falsePositives}/10000"); // theory ≈ 1%
    }

    [Fact]
    public void A_flipped_byte_in_a_data_block_is_detected()
    {
        var table = WriteTable(Entries(100));
        table.Release(); // close before corrupting

        string path = _dir.File("000001.sst");
        byte[] bytes = File.ReadAllBytes(path);
        bytes[10] ^= 0xFF;
        File.WriteAllBytes(path, bytes);

        var reopened = SSTableReader.Open(path, 1); // footer, index, bloom are intact
        reopened.AddRef();
        try
        {
            Assert.Throws<InvalidDataException>(() => reopened.Get(Bytes.Of("key-000000"), out _));
        }
        finally
        {
            reopened.Release();
        }
    }

    [Fact]
    public void A_truncated_file_is_rejected_on_open()
    {
        var table = WriteTable(Entries(100));
        table.Release();
        string path = _dir.File("000001.sst");
        byte[] bytes = File.ReadAllBytes(path);
        File.WriteAllBytes(path, bytes[..^7]);
        Assert.Throws<InvalidDataException>(() => SSTableReader.Open(path, 1));
    }

    [Fact]
    public void Keys_must_be_strictly_increasing()
    {
        using var writer = new SSTableWriter(_dir.File("bad.sst"), 512, 10);
        writer.Add(new KvEntry(Bytes.Of("b"), Bytes.Of("1")));
        Assert.Throws<InvalidOperationException>(() => writer.Add(new KvEntry(Bytes.Of("a"), Bytes.Of("2"))));
        Assert.Throws<InvalidOperationException>(() => writer.Add(new KvEntry(Bytes.Of("b"), Bytes.Of("2"))));
    }
}

using Kv.Storage.Lsm;
using Kv.Storage.SSTable;

namespace Kv.Storage.Tests;

public class LsmStoreTests : IDisposable
{
    private readonly TempDir _dir = new();

    public void Dispose() => _dir.Dispose();

    private StoreOptions SmallOptions(bool sync = false) => new()
    {
        Directory = _dir.Path,
        SyncWrites = sync,
        MemtableSizeBytes = 8 * 1024,
        BlockSizeBytes = 512,
        TargetFileSizeBytes = 16 * 1024,
        Level0CompactionTrigger = 3,
    };

    [Fact]
    public void Put_get_overwrite_delete()
    {
        using var store = LsmStore.Open(new StoreOptions { Directory = _dir.Path });
        Assert.Null(store.Get("a"));
        store.Put("a", "1");
        Assert.Equal("1", store.Get("a"));
        store.Put("a", "2");
        Assert.Equal("2", store.Get("a"));
        store.Delete("a");
        Assert.Null(store.Get("a"));
        store.Delete("never-existed"); // deleting a missing key is fine
    }

    [Fact]
    public void Data_survives_reopen_from_wal_only()
    {
        using (var store = LsmStore.Open(new StoreOptions { Directory = _dir.Path }))
        {
            store.Put("x", "1");
            store.Put("y", "2");
            store.Delete("x");
        }
        using (var store = LsmStore.Open(new StoreOptions { Directory = _dir.Path }))
        {
            Assert.Null(store.Get("x"));
            Assert.Equal("2", store.Get("y"));
            Assert.Equal(0, store.GetStats().Level0Tables);
        }
    }

    [Fact]
    public void Data_survives_reopen_after_flush_and_compaction()
    {
        using (var store = LsmStore.Open(SmallOptions()))
        {
            for (int i = 0; i < 500; i++) store.Put($"k{i:D4}", $"v{i}");
            store.Flush();
            for (int i = 0; i < 500; i += 2) store.Delete($"k{i:D4}");
            store.Compact();
            Assert.Equal(0, store.GetStats().Level0Tables);
            Assert.True(store.GetStats().Level1Tables > 0);
        }
        using (var store = LsmStore.Open(SmallOptions()))
        {
            for (int i = 0; i < 500; i++)
                Assert.Equal(i % 2 == 0 ? null : $"v{i}", store.Get($"k{i:D4}"));
        }
    }

    [Fact]
    public void Randomized_operations_match_a_model_through_flushes_compactions_and_reopen()
    {
        var model = new Model();
        var rng = new Random(42);
        var store = LsmStore.Open(SmallOptions());
        try
        {
            for (int i = 0; i < 20_000; i++)
            {
                byte[] key = Bytes.Of($"key-{rng.Next(2_000):D5}");
                var batch = new WriteBatch();
                if (rng.Next(4) == 0) batch.Delete(key);
                else batch.Put(key, Bytes.Of($"value-{i}-{new string('z', rng.Next(80))}"));
                store.Write(batch);
                model.Apply(batch);

                if (i % 97 == 0)
                {
                    byte[] probe = Bytes.Of($"key-{rng.Next(2_000):D5}");
                    bool expected = model.Data.TryGetValue(probe, out var expectedValue);
                    Assert.Equal(expected, store.TryGet(probe, out var actual));
                    if (expected) Assert.Equal(expectedValue, actual);
                }
                if (i == 10_000)
                {
                    store.Dispose();
                    store = LsmStore.Open(SmallOptions());
                }
            }

            var stats = store.GetStats();
            Assert.True(stats.Flushes > 5, $"expected flushes, got {stats.Flushes}");
            Assert.True(stats.Compactions > 0, "expected at least one compaction");
            Assert.True(model.SameAs(store.Scan()));
        }
        finally
        {
            store.Dispose();
        }

        using var reopened = LsmStore.Open(SmallOptions());
        Assert.True(model.SameAs(reopened.Scan()));
        foreach (var (k, v) in model.Data)
        {
            Assert.True(reopened.TryGet(k, out var actual));
            Assert.Equal(v, actual);
        }
    }

    [Fact]
    public void Scan_honours_start_and_end_bounds()
    {
        using var store = LsmStore.Open(SmallOptions());
        foreach (var k in new[] { "a", "b", "c", "d", "e" }) store.Put(k, k);
        store.Flush();
        store.Put("bb", "bb");
        store.Delete("c");

        var keys = store.Scan(Bytes.Of("b"), Bytes.Of("d")).Select(kv => Bytes.Str(kv.Key)).ToList();
        Assert.Equal(["b", "bb"], keys);
        Assert.Equal(["a", "b", "bb", "d", "e"], store.Scan().Select(kv => Bytes.Str(kv.Key)));
    }

    [Fact]
    public void Write_batches_apply_all_operations()
    {
        using var store = LsmStore.Open(SmallOptions());
        store.Put("old", "x");
        store.Write(new WriteBatch().Put(Bytes.Of("a"), Bytes.Of("1")).Put(Bytes.Of("b"), Bytes.Of("2")).Delete(Bytes.Of("old")));
        Assert.Equal("1", store.Get("a"));
        Assert.Equal("2", store.Get("b"));
        Assert.Null(store.Get("old"));
    }

    [Fact]
    public void Compaction_drops_overwritten_versions_and_tombstones()
    {
        using (var store = LsmStore.Open(SmallOptions()))
        {
            for (int round = 0; round < 3; round++)
            {
                for (int i = 0; i < 300; i++) store.Put($"k{i:D4}", $"round-{round}");
                store.Flush();
            }
            for (int i = 0; i < 300; i++)
            {
                if (i % 3 == 0) store.Delete($"k{i:D4}");
            }
            store.Compact();
        }

        long entries = 0;
        foreach (string path in Directory.GetFiles(_dir.Path, "*.sst"))
        {
            var table = SSTableReader.Open(path, 0);
            entries += table.EntryCount;
            table.CloseUnreferenced();
        }
        Assert.Equal(200, entries); // one live version of each surviving key, no tombstones
    }

    [Fact]
    public void Only_live_files_remain_after_compaction()
    {
        using var store = LsmStore.Open(SmallOptions());
        for (int i = 0; i < 3_000; i++) store.Put($"k{i % 700:D4}", $"value-{i}-{new string('q', 40)}");
        store.Compact();

        var (l0, l1) = store.GetTableNumbers();
        var live = l0.Concat(l1).Select(n => $"{n:D6}.sst").ToHashSet();
        var tables = Directory.GetFiles(_dir.Path, "*.sst").Select(f => Path.GetFileName(f)!).ToHashSet();
        Assert.Equal(live, tables);
        Assert.Single(Directory.GetFiles(_dir.Path, "*.wal"));
        Assert.Empty(Directory.GetFiles(_dir.Path, "*.tmp"));
    }

    [Fact]
    public void A_second_instance_cannot_open_the_same_directory()
    {
        using var store = LsmStore.Open(SmallOptions());
        Assert.Throws<InvalidOperationException>(() => LsmStore.Open(SmallOptions()));
    }

    [Fact]
    public void An_open_scan_keeps_working_while_compaction_retires_its_tables()
    {
        using var store = LsmStore.Open(SmallOptions());
        for (int i = 0; i < 1_000; i++) store.Put($"k{i:D4}", $"v{i}");
        store.Flush();

        using var scan = store.Scan().GetEnumerator();
        Assert.True(scan.MoveNext());

        for (int i = 0; i < 1_000; i++) store.Put($"k{i:D4}", $"new{i}");
        store.Compact(); // replaces the table the scan is reading

        int count = 1;
        while (scan.MoveNext()) count++;
        Assert.Equal(1_000, count);
        Assert.Equal("new5", store.Get("k0005"));
    }

    [Fact]
    public async Task Readers_see_monotonic_values_while_writes_flush_and_compact()
    {
        using var store = LsmStore.Open(SmallOptions());
        const int keys = 200;
        const int rounds = 40;
        var writer = Task.Run(() =>
        {
            for (int round = 1; round <= rounds; round++)
                for (int k = 0; k < keys; k++)
                    store.Put($"key-{k:D3}", $"{round:D4}-{new string('p', 30)}");
        });

        var readers = Enumerable.Range(0, 3).Select(seed => Task.Run(() =>
        {
            var rng = new Random(seed);
            var lastSeen = new int[keys];
            while (!writer.IsCompleted)
            {
                int k = rng.Next(keys);
                string? value = store.Get($"key-{k:D3}");
                int round = value is null ? 0 : int.Parse(value[..4]);
                Assert.True(round >= lastSeen[k], $"key {k} went back in time: {lastSeen[k]} -> {round}");
                lastSeen[k] = round;
            }
        })).ToArray();

        await writer;
        await Task.WhenAll(readers);
        Assert.True(store.GetStats().Compactions > 0);
        for (int k = 0; k < keys; k++) Assert.StartsWith($"{rounds:D4}-", store.Get($"key-{k:D3}"));
    }
}

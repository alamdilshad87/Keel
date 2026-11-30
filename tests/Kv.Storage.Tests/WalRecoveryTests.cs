using Kv.Storage.Lsm;
using Kv.Storage.Wal;

namespace Kv.Storage.Tests;

/// <summary>
/// Power-loss style torn writes: the WAL is cut or corrupted at arbitrary byte offsets and recovery
/// must yield exactly the batches that are complete and intact, in order, with no partial batch.
/// </summary>
public class WalRecoveryTests : IDisposable
{
    private readonly TempDir _dir = new();

    public void Dispose() => _dir.Dispose();

    private static List<WriteBatch> MakeBatches(int count)
    {
        var batches = new List<WriteBatch>();
        for (int i = 0; i < count; i++)
        {
            var b = new WriteBatch().Put(Bytes.Of($"k{i % 7}"), Bytes.Of($"v{i}"));
            if (i % 4 == 0) b.Put(Bytes.Of($"pair-{i}"), Bytes.Of("left")).Put(Bytes.Of($"pair-{i}-b"), Bytes.Of("right"));
            if (i % 5 == 0) b.Delete(Bytes.Of($"k{(i + 3) % 7}"));
            batches.Add(b);
        }
        return batches;
    }

    /// <summary>Writes the batches through a real store and returns the WAL bytes plus each record's end offset.</summary>
    private (byte[] Wal, List<long> RecordEnds) WriteWal(List<WriteBatch> batches)
    {
        var ends = new List<long>();
        string storeDir = Path.Combine(_dir.Path, "source");
        using (var store = LsmStore.Open(new StoreOptions { Directory = storeDir }))
        {
            long offset = 0;
            foreach (var b in batches)
            {
                store.Write(b);
                offset += WalWriter.HeaderSize + b.EncodedSize;
                ends.Add(offset);
            }
        }
        string wal = Directory.GetFiles(storeDir, "*.wal").Single(f => new FileInfo(f).Length > 0);
        return (File.ReadAllBytes(wal), ends);
    }

    [Fact]
    public async Task Truncating_the_log_at_every_byte_recovers_exactly_the_complete_records()
    {
        var batches = MakeBatches(40);
        var (wal, ends) = WriteWal(batches);
        Assert.Equal(ends[^1], wal.Length);

        string path = _dir.File("cut.wal");
        for (int cut = 0; cut <= wal.Length; cut++)
        {
            await File.WriteAllBytesAsync(path, wal[..cut]);
            int replayed = 0;
            var result = await WalReader.ReplayAsync(path, _ => replayed++);

            int complete = ends.Count(e => e <= cut);
            Assert.Equal(complete, replayed);
            Assert.Equal(complete, result.Records);
            Assert.Equal(cut != (complete == 0 ? 0 : ends[complete - 1]), result.TornTail);
        }
    }

    [Fact]
    public async Task A_corrupted_byte_stops_replay_at_that_record()
    {
        var batches = MakeBatches(30);
        var (wal, ends) = WriteWal(batches);
        string path = _dir.File("corrupt.wal");
        var rng = new Random(7);

        for (int trial = 0; trial < 200; trial++)
        {
            byte[] copy = (byte[])wal.Clone();
            int position = rng.Next(copy.Length);
            copy[position] ^= (byte)(1 << rng.Next(8));
            await File.WriteAllBytesAsync(path, copy);

            int replayed = 0;
            var result = await WalReader.ReplayAsync(path, _ => replayed++);
            int damagedRecord = ends.FindIndex(e => e > position);
            Assert.Equal(damagedRecord, replayed);
            Assert.True(result.TornTail);
        }
    }

    [Fact]
    public void Store_recovers_a_prefix_of_batches_and_never_half_a_batch()
    {
        var batches = MakeBatches(25);
        var (wal, ends) = WriteWal(batches);
        var rng = new Random(3);

        for (int trial = 0; trial < 25; trial++)
        {
            int cut = rng.Next(wal.Length + 1);
            string dir = Path.Combine(_dir.Path, $"trial-{trial}");
            Directory.CreateDirectory(dir);
            File.WriteAllBytes(Path.Combine(dir, "000001.wal"), wal[..cut]);

            var expected = new Model();
            foreach (var b in batches.Take(ends.Count(e => e <= cut))) expected.Apply(b);

            using (var store = LsmStore.Open(new StoreOptions { Directory = dir }))
            {
                Assert.True(expected.SameAs(store.Scan()), $"cut at {cut} recovered the wrong state");
                store.Put("after-recovery", "ok"); // goes to a fresh WAL, the torn one is left as-is
            }
            using (var store = LsmStore.Open(new StoreOptions { Directory = dir }))
            {
                Assert.Equal("ok", store.Get("after-recovery"));
                expected.Apply(new WriteBatch().Put(Bytes.Of("after-recovery"), Bytes.Of("ok")));
                Assert.True(expected.SameAs(store.Scan()));
            }
        }
    }
}

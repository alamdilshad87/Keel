using System.Text;

namespace Kv.Storage.CrashWriter;

/// <summary>
/// Deterministic write workload shared by the crash-writer process and the test that checks it:
/// given the same seed, both sides generate the identical sequence of batches.
/// </summary>
public static class Workload
{
    public const int KeySpace = 400;

    public static IEnumerable<WriteBatch> Batches(int seed)
    {
        var rng = new Random(seed);
        for (int i = 0; ; i++)
        {
            var batch = new WriteBatch();
            int ops = rng.Next(6) == 0 ? rng.Next(2, 6) : 1; // some multi-op batches to check atomicity
            for (int j = 0; j < ops; j++)
            {
                byte[] key = Encoding.UTF8.GetBytes($"key-{rng.Next(KeySpace):D4}");
                if (rng.Next(8) == 0)
                {
                    batch.Delete(key);
                }
                else
                {
                    string value = $"batch-{i}-op-{j}-" + new string((char)('a' + rng.Next(26)), rng.Next(16, 600));
                    batch.Put(key, Encoding.UTF8.GetBytes(value));
                }
            }
            yield return batch;
        }
    }

    /// <summary>Small sizes so a few seconds of writing exercises many flushes and compactions.</summary>
    public static StoreOptions Options(string directory) => new()
    {
        Directory = directory,
        SyncWrites = true,
        MemtableSizeBytes = 16 * 1024,
        BlockSizeBytes = 1024,
        TargetFileSizeBytes = 32 * 1024,
        Level0CompactionTrigger = 3,
    };
}

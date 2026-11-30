using Kv.Storage.CrashWriter;
using Kv.Storage.Lsm;

namespace Kv.Storage.Tests;

/// <summary>
/// Simulates a crash at each step of a flush or compaction: the fault hook throws there, which halts
/// background work with the files on disk exactly as a crash would leave them. The store is then
/// closed without any cleanup and reopened, and must hold every acknowledged write with no leftovers.
/// </summary>
public class CrashPointTests : IDisposable
{
    private readonly TempDir _dir = new();

    public void Dispose() => _dir.Dispose();

    private sealed class SimulatedCrash(string point) : Exception($"simulated crash at {point}");

    public static TheoryData<string, int> CrashPoints => new()
    {
        { FaultPoints.FlushTableWritten, 1 },
        { FaultPoints.FlushManifestSaved, 1 },
        { FaultPoints.ManifestBeforeRename, 1 },  // during the first flush's manifest update
        { FaultPoints.ManifestBeforeRename, 4 },  // during the first compaction's manifest update
        { FaultPoints.CompactionTablesWritten, 1 },
        { FaultPoints.CompactionManifestSaved, 1 },
        { FaultPoints.FlushTableWritten, 6 },     // a later flush, with compacted data already in L1
    };

    [Theory]
    [MemberData(nameof(CrashPoints))]
    public void Recovers_every_acknowledged_write_after_a_crash_at(string point, int occurrence)
    {
        int hits = 0;
        bool fired = false;
        var options = new StoreOptions
        {
            Directory = _dir.Path,
            MemtableSizeBytes = 16 * 1024,
            BlockSizeBytes = 1024,
            TargetFileSizeBytes = 32 * 1024,
            Level0CompactionTrigger = 3,
            FaultInjector = p =>
            {
                if (p == point && ++hits == occurrence)
                {
                    fired = true;
                    throw new SimulatedCrash(p);
                }
            },
        };

        var model = new Model();
        var store = LsmStore.Open(options);
        foreach (var batch in Workload.Batches(seed: occurrence * 31 + point.Length).Take(4_000))
        {
            try
            {
                store.Write(batch);
            }
            catch (InvalidOperationException)
            {
                break; // background work died at the crash point; this write was not acknowledged
            }
            model.Apply(batch);
        }
        store.Dispose(); // only closes handles: nothing is flushed or cleaned up
        Assert.True(fired, $"crash point {point} #{occurrence} was never reached");

        using var recovered = LsmStore.Open(new StoreOptions
        {
            Directory = _dir.Path,
            MemtableSizeBytes = 16 * 1024,
            Level0CompactionTrigger = 3,
        });
        Assert.True(model.SameAs(recovered.Scan()), "recovered state differs from acknowledged writes");

        // The store keeps working: everything still matches after a full compaction. Compact() also
        // waits out any compaction that recovery itself triggered, so the directory is quiet below.
        recovered.Compact();
        Assert.True(model.SameAs(recovered.Scan()));

        // No half-written or orphaned files survive.
        var (l0, l1) = recovered.GetTableNumbers();
        var live = l0.Concat(l1).Select(n => $"{n:D6}.sst").ToHashSet();
        Assert.Equal(live, Directory.GetFiles(_dir.Path, "*.sst").Select(f => Path.GetFileName(f)!).ToHashSet());
        Assert.Empty(Directory.GetFiles(_dir.Path, "*.tmp"));
        Assert.Single(Directory.GetFiles(_dir.Path, "*.wal"));
    }
}

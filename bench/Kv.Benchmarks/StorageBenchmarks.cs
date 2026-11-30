using System.Text;
using BenchmarkDotNet.Attributes;
using Kv.Storage;
using Kv.Storage.Lsm;

namespace Kv.Benchmarks;

/// <summary>The LSM engine on its own: point writes, point reads (hits and bloom-filtered misses), scans.</summary>
[MemoryDiagnoser]
public class StorageBenchmarks
{
    private const int Preloaded = 100_000;
    private string _dir = "";
    private LsmStore _store = null!;
    private LsmStore _syncStore = null!;
    private byte[][] _keys = [];
    private byte[][] _missing = [];
    private readonly byte[] _value = Encoding.UTF8.GetBytes(new string('v', 100));
    private long _i;

    [GlobalSetup]
    public void Setup()
    {
        _dir = Path.Combine(Path.GetTempPath(), "keel-bench", Guid.NewGuid().ToString("N"));
        _store = LsmStore.Open(new StoreOptions { Directory = Path.Combine(_dir, "nosync"), SyncWrites = false });
        _syncStore = LsmStore.Open(new StoreOptions { Directory = Path.Combine(_dir, "sync"), SyncWrites = true });
        _keys = Enumerable.Range(0, Preloaded).Select(i => Encoding.UTF8.GetBytes($"key-{i:D8}")).ToArray();
        _missing = Enumerable.Range(0, Preloaded).Select(i => Encoding.UTF8.GetBytes($"nope-{i:D8}")).ToArray();
        var batch = new WriteBatch();
        foreach (var key in _keys)
        {
            batch.Put(key, _value);
            if (batch.Count == 1_000)
            {
                _store.Write(batch);
                batch.Clear();
            }
        }
        _store.Compact(); // reads below hit SSTables + bloom filters, not just the memtable
    }

    [GlobalCleanup]
    public void Cleanup()
    {
        _store.Dispose();
        _syncStore.Dispose();
        try { Directory.Delete(_dir, recursive: true); } catch (IOException) { }
    }

    [Benchmark(Description = "Put (WAL, no fsync)")]
    public void Put() => _store.Put(_keys[(int)(_i++ % Preloaded)], _value);

    [Benchmark(Description = "Put (WAL + fsync)")]
    public void PutSynced() => _syncStore.Put(_keys[(int)(_i++ % Preloaded)], _value);

    [Benchmark(Description = "Get (hit, from SSTable)")]
    public bool GetHit() => _store.TryGet(_keys[(int)(_i++ * 7919L % Preloaded)], out _);

    [Benchmark(Description = "Get (miss, bloom filter)")]
    public bool GetMiss() => _store.TryGet(_missing[(int)(_i++ % Preloaded)], out _);

    [Benchmark(Description = "Scan 100 keys")]
    public int Scan100()
    {
        int n = 0;
        foreach (var _ in _store.Scan(_keys[(int)(_i++ * 7919L % (Preloaded - 200))]))
        {
            if (++n == 100) break;
        }
        return n;
    }
}

namespace Kv.Storage;

public sealed class StoreOptions
{
    public required string Directory { get; init; }

    /// <summary>fsync the WAL after every write. Turning this off trades durability on power loss for throughput.</summary>
    public bool SyncWrites { get; init; } = true;

    /// <summary>Memtable size (approximate bytes) at which it is frozen and flushed to an L0 SSTable.</summary>
    public int MemtableSizeBytes { get; init; } = 4 * 1024 * 1024;

    /// <summary>Data block size inside an SSTable.</summary>
    public int BlockSizeBytes { get; init; } = 4 * 1024;

    /// <summary>Compaction output files are split once they reach this size.</summary>
    public long TargetFileSizeBytes { get; init; } = 2 * 1024 * 1024;

    /// <summary>Number of L0 tables that triggers an L0 → L1 compaction.</summary>
    public int Level0CompactionTrigger { get; init; } = 4;

    public int BloomBitsPerKey { get; init; } = 10;

    /// <summary>Test hook: invoked at named points in flush/compaction so tests can simulate a crash there.</summary>
    internal Action<string>? FaultInjector { get; init; }

    internal void Validate()
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(Directory);
        ArgumentOutOfRangeException.ThrowIfLessThan(MemtableSizeBytes, 1024);
        ArgumentOutOfRangeException.ThrowIfLessThan(BlockSizeBytes, 256);
        ArgumentOutOfRangeException.ThrowIfLessThan(TargetFileSizeBytes, 4096);
        ArgumentOutOfRangeException.ThrowIfLessThan(Level0CompactionTrigger, 2);
        ArgumentOutOfRangeException.ThrowIfLessThan(BloomBitsPerKey, 1);
    }
}

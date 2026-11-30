namespace Kv.Storage;

public sealed record StoreStats(
    int Level0Tables,
    int Level1Tables,
    long MemtableBytes,
    bool FlushPending,
    long Flushes,
    long Compactions,
    long BytesFlushed,
    long BytesCompacted);

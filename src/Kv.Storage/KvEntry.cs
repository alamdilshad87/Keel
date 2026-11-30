namespace Kv.Storage;

/// <summary>An internal entry: a null <see cref="Value"/> is a tombstone that shadows older versions of the key.</summary>
internal readonly record struct KvEntry(byte[] Key, byte[]? Value)
{
    public bool IsTombstone => Value is null;
}

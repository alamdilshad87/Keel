using System.Diagnostics.CodeAnalysis;

namespace Kv.Storage;

/// <summary>An ordered, durable byte-key/byte-value store.</summary>
public interface IKeyValueStore : IDisposable
{
    void Put(ReadOnlySpan<byte> key, ReadOnlySpan<byte> value);

    void Delete(ReadOnlySpan<byte> key);

    /// <summary>Applies every operation in the batch atomically: after a crash either all of them survive or none do.</summary>
    void Write(WriteBatch batch);

    bool TryGet(ReadOnlySpan<byte> key, [NotNullWhen(true)] out byte[]? value);

    /// <summary>
    /// Live entries in key order within [<paramref name="startInclusive"/>, <paramref name="endExclusive"/>).
    /// The scan pins a consistent set of on-disk tables; writes made while it runs may or may not appear.
    /// </summary>
    IEnumerable<KeyValuePair<byte[], byte[]>> Scan(byte[]? startInclusive = null, byte[]? endExclusive = null);
}

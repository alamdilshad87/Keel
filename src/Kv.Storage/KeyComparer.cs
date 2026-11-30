namespace Kv.Storage;

/// <summary>Lexicographic (unsigned byte-wise) ordering used for every key in the engine.</summary>
public sealed class KeyComparer : IComparer<byte[]>
{
    public static readonly KeyComparer Instance = new();

    public int Compare(byte[]? x, byte[]? y) => x.AsSpan().SequenceCompareTo(y);
}

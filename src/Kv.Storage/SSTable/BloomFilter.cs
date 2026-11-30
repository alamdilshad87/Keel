using System.IO.Hashing;

namespace Kv.Storage.SSTable;

/// <summary>
/// Standard bloom filter with double hashing over a single 64-bit XxHash3 of the key
/// (Kirsch–Mitzenmacher). Encoded as <c>[bit array][u8 probeCount]</c>.
/// </summary>
internal sealed class BloomFilter
{
    private readonly byte[] _bits;
    private readonly int _probes;
    private readonly ulong _bitCount;

    private BloomFilter(byte[] bits, int probes)
    {
        _bits = bits;
        _probes = probes;
        _bitCount = (ulong)bits.Length * 8;
    }

    public static byte[] Build(IReadOnlyList<ulong> keyHashes, int bitsPerKey)
    {
        // k = ln(2) * bits/key minimizes the false-positive rate (≈1% at 10 bits/key).
        int probes = Math.Clamp((int)Math.Round(bitsPerKey * 0.69), 1, 30);
        long bitCount = Math.Max(64, (long)keyHashes.Count * bitsPerKey);
        int byteCount = (int)((bitCount + 7) / 8);
        var encoded = new byte[byteCount + 1];
        var filter = new BloomFilter(encoded.AsSpan(0, byteCount).ToArray(), probes);
        foreach (ulong hash in keyHashes) filter.Add(hash);
        filter._bits.CopyTo(encoded, 0);
        encoded[byteCount] = (byte)probes;
        return encoded;
    }

    public static BloomFilter Decode(ReadOnlySpan<byte> encoded)
    {
        if (encoded.Length < 2) throw new InvalidDataException("Bloom filter too short.");
        int probes = encoded[^1];
        if (probes is < 1 or > 30) throw new InvalidDataException("Bad bloom probe count.");
        return new BloomFilter(encoded[..^1].ToArray(), probes);
    }

    public static ulong Hash(ReadOnlySpan<byte> key) => XxHash3.HashToUInt64(key);

    public bool MayContain(ReadOnlySpan<byte> key) => MayContainHash(Hash(key));

    public bool MayContainHash(ulong hash)
    {
        ulong h1 = hash;
        ulong h2 = (hash >> 32) | (hash << 32) | 1; // odd step so probes cycle the whole table
        for (int i = 0; i < _probes; i++)
        {
            ulong bit = (h1 + (ulong)i * h2) % _bitCount;
            if ((_bits[bit >> 3] & (1 << (int)(bit & 7))) == 0) return false;
        }
        return true;
    }

    private void Add(ulong hash)
    {
        ulong h1 = hash;
        ulong h2 = (hash >> 32) | (hash << 32) | 1;
        for (int i = 0; i < _probes; i++)
        {
            ulong bit = (h1 + (ulong)i * h2) % _bitCount;
            _bits[bit >> 3] |= (byte)(1 << (int)(bit & 7));
        }
    }
}

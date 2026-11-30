namespace Kv.Storage.Format;

/// <summary>LEB128-style unsigned varints (7 bits per byte, high bit = continuation).</summary>
internal static class VarInt
{
    public const int MaxLength32 = 5;

    public static int Size(uint value)
    {
        int n = 1;
        while (value >= 0x80) { value >>= 7; n++; }
        return n;
    }

    public static int Write(Span<byte> destination, uint value)
    {
        int i = 0;
        while (value >= 0x80)
        {
            destination[i++] = (byte)(value | 0x80);
            value >>= 7;
        }
        destination[i++] = (byte)value;
        return i;
    }

    /// <summary>Returns false if the input is truncated or the varint is malformed.</summary>
    public static bool TryRead(ReadOnlySpan<byte> source, out uint value, out int bytesRead)
    {
        value = 0;
        bytesRead = 0;
        int shift = 0;
        while (bytesRead < source.Length && bytesRead < MaxLength32)
        {
            byte b = source[bytesRead++];
            value |= (uint)(b & 0x7F) << shift;
            if ((b & 0x80) == 0) return true;
            shift += 7;
        }
        return false;
    }

    public static uint Read(ReadOnlySpan<byte> source, ref int offset)
    {
        if (!TryRead(source[offset..], out uint value, out int n))
            throw new InvalidDataException("Malformed varint.");
        offset += n;
        return value;
    }

    /// <summary>Reads a varint length followed by that many bytes.</summary>
    public static ReadOnlySpan<byte> ReadLengthPrefixed(ReadOnlySpan<byte> source, ref int offset)
    {
        uint length = Read(source, ref offset);
        if (length > (uint)(source.Length - offset)) throw new InvalidDataException("Length prefix exceeds buffer.");
        var slice = source.Slice(offset, (int)length);
        offset += (int)length;
        return slice;
    }

    public static int WriteLengthPrefixed(Span<byte> destination, ReadOnlySpan<byte> data)
    {
        int n = Write(destination, (uint)data.Length);
        data.CopyTo(destination[n..]);
        return n + data.Length;
    }

    public static int LengthPrefixedSize(int length) => Size((uint)length) + length;
}

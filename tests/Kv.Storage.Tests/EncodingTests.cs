using Kv.Storage.Format;

namespace Kv.Storage.Tests;

public class EncodingTests
{
    [Theory]
    [InlineData(0u)]
    [InlineData(1u)]
    [InlineData(127u)]
    [InlineData(128u)]
    [InlineData(16_383u)]
    [InlineData(16_384u)]
    [InlineData(uint.MaxValue)]
    public void VarInt_round_trips(uint value)
    {
        Span<byte> buffer = stackalloc byte[VarInt.MaxLength32];
        int written = VarInt.Write(buffer, value);
        Assert.Equal(VarInt.Size(value), written);
        Assert.True(VarInt.TryRead(buffer[..written], out uint read, out int consumed));
        Assert.Equal(value, read);
        Assert.Equal(written, consumed);
    }

    [Fact]
    public void VarInt_rejects_truncated_input()
    {
        Span<byte> buffer = stackalloc byte[VarInt.MaxLength32];
        int written = VarInt.Write(buffer, 300_000);
        Assert.False(VarInt.TryRead(buffer[..(written - 1)], out _, out _));
    }

    [Fact]
    public void WriteBatch_round_trips_puts_deletes_and_empty_values()
    {
        var batch = new WriteBatch()
            .Put(Bytes.Of("a"), Bytes.Of("1"))
            .Delete(Bytes.Of("b"))
            .Put(Bytes.Of("c"), ReadOnlySpan<byte>.Empty);

        var buffer = new byte[batch.EncodedSize];
        batch.Encode(buffer);
        var decoded = WriteBatch.Decode(buffer);

        Assert.Equal(3, decoded.Count);
        Assert.Equal("a", Bytes.Str(decoded.Operations[0].Key));
        Assert.Equal("1", Bytes.Str(decoded.Operations[0].Value!));
        Assert.Null(decoded.Operations[1].Value);
        Assert.NotNull(decoded.Operations[2].Value);
        Assert.Empty(decoded.Operations[2].Value!);
    }

    [Fact]
    public void WriteBatch_decode_rejects_garbage()
    {
        var batch = new WriteBatch().Put(Bytes.Of("key"), Bytes.Of("value"));
        var buffer = new byte[batch.EncodedSize];
        batch.Encode(buffer);

        Assert.Throws<InvalidDataException>(() => WriteBatch.Decode(buffer.AsSpan(0, buffer.Length - 1)));
        buffer[4] = 9; // unknown op kind
        Assert.Throws<InvalidDataException>(() => WriteBatch.Decode(buffer));
    }

    [Fact]
    public void Empty_keys_are_rejected()
    {
        Assert.Throws<ArgumentException>(() => new WriteBatch().Put(ReadOnlySpan<byte>.Empty, Bytes.Of("v")));
    }
}

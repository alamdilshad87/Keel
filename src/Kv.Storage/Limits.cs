namespace Kv.Storage;

internal static class Limits
{
    public const int MaxKeyLength = 64 * 1024;
    public const int MaxValueLength = 16 * 1024 * 1024;
    public const int MaxWalRecordLength = 64 * 1024 * 1024;

    public static void ValidateKey(ReadOnlySpan<byte> key)
    {
        if (key.IsEmpty) throw new ArgumentException("Keys must not be empty.", nameof(key));
        if (key.Length > MaxKeyLength) throw new ArgumentException($"Keys are limited to {MaxKeyLength} bytes.", nameof(key));
    }

    public static void ValidateValue(ReadOnlySpan<byte> value)
    {
        if (value.Length > MaxValueLength) throw new ArgumentException($"Values are limited to {MaxValueLength} bytes.", nameof(value));
    }
}

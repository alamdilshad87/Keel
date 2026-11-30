namespace Kv.Simulator;

public enum OpKind { Put, Get, Delete }

/// <summary>
/// One client operation as observed from outside the system: when it was invoked, when (if ever) it
/// returned, and what it returned. <see cref="Return"/> is <see cref="long.MaxValue"/> when the client
/// gave up without learning the outcome: such a write may or may not have taken effect.
/// </summary>
public sealed record Operation(
    int Id,
    int Client,
    OpKind Kind,
    string Key,
    string? Input,
    string? Output,
    long Call,
    long Return)
{
    public bool OutcomeUnknown => Return == long.MaxValue;

    public override string ToString()
    {
        string ret = OutcomeUnknown ? "∞" : Return.ToString();
        return Kind switch
        {
            OpKind.Put => $"[{Call,6}..{ret,6}] c{Client} put({Key}, {Input})",
            OpKind.Delete => $"[{Call,6}..{ret,6}] c{Client} delete({Key})",
            _ => $"[{Call,6}..{ret,6}] c{Client} get({Key}) -> {Output ?? "nil"}",
        };
    }
}

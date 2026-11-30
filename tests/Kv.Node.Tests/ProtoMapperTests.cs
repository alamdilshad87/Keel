using Google.Protobuf;
using Kv.Node.Transport;
using Kv.Raft;

namespace Kv.Node.Tests;

public class ProtoMapperTests
{
    public static TheoryData<RaftMessage> Messages => new()
    {
        new RequestVote { From = 1, To = 2, Term = 3, LastLogIndex = 10, LastLogTerm = 2, PreVote = true },
        new RequestVoteResponse { From = 2, To = 1, Term = 3, Granted = true, PreVote = false },
        new AppendEntries
        {
            From = 1, To = 3, Term = 4, PrevLogIndex = 9, PrevLogTerm = 3, LeaderCommit = 8, ReadSeq = 77,
            Entries = [new LogEntry(10, 4, EntryKind.NoOp, []), new LogEntry(11, 4, EntryKind.Command, [1, 2, 3])],
        },
        new AppendEntriesResponse { From = 3, To = 1, Term = 4, Success = false, MatchIndex = 0, ConflictIndex = 7, ReadSeq = 77 },
        new InstallSnapshot { From = 1, To = 2, Term = 5, LastIncludedIndex = 100, LastIncludedTerm = 4, Offset = 512, Data = [9, 9], Done = true },
        new InstallSnapshotResponse { From = 2, To = 1, Term = 5, LastIncludedIndex = 100, NextOffset = 514, Done = true },
    };

    [Theory]
    [MemberData(nameof(Messages))]
    public void Every_message_type_survives_the_wire(RaftMessage message)
    {
        var back = ProtoMapper.FromProto(Kv.Node.Protos.RaftEnvelope.Parser.ParseFrom(ProtoMapper.ToProto(message).ToByteArray()));
        Assert.Equal(message.GetType(), back.GetType());
        Assert.Equal(Describe(message), Describe(back));
    }

    // Records compare collections/arrays by reference, so compare a structural rendering instead.
    private static string Describe(RaftMessage m) => m switch
    {
        AppendEntries a => (a with { Entries = [] }).ToString() + string.Join(";", a.Entries.Select(e => $"{e.Index}/{e.Term}/{e.Kind}/{Convert.ToHexString(e.Data)}")),
        InstallSnapshot s => (s with { Data = [] }).ToString() + Convert.ToHexString(s.Data),
        _ => m.ToString(),
    };
}

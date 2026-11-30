using Google.Protobuf;
using Kv.Node.Protos;
using Kv.Raft;

namespace Kv.Node.Transport;

/// <summary>Converts between the pure Raft message records and their protobuf wire form.</summary>
internal static class ProtoMapper
{
    public static RaftEnvelope ToProto(RaftMessage m)
    {
        var env = new RaftEnvelope { From = m.From, To = m.To, Term = m.Term };
        switch (m)
        {
            case RequestVote v:
                env.VoteRequest = new VoteRequest { LastLogIndex = v.LastLogIndex, LastLogTerm = v.LastLogTerm, PreVote = v.PreVote };
                break;
            case RequestVoteResponse r:
                env.VoteResponse = new VoteResponse { Granted = r.Granted, PreVote = r.PreVote };
                break;
            case AppendEntries a:
                var append = new Append { PrevLogIndex = a.PrevLogIndex, PrevLogTerm = a.PrevLogTerm, LeaderCommit = a.LeaderCommit, ReadSeq = a.ReadSeq };
                foreach (var e in a.Entries)
                    append.Entries.Add(new Entry { Index = e.Index, Term = e.Term, Kind = (int)e.Kind, Data = UnsafeByteOperations.UnsafeWrap(e.Data) });
                env.Append = append;
                break;
            case AppendEntriesResponse r:
                env.AppendResponse = new AppendResponse { Success = r.Success, MatchIndex = r.MatchIndex, ConflictIndex = r.ConflictIndex, ReadSeq = r.ReadSeq };
                break;
            case InstallSnapshot s:
                env.Snapshot = new SnapshotChunk
                {
                    LastIncludedIndex = s.LastIncludedIndex, LastIncludedTerm = s.LastIncludedTerm,
                    Offset = s.Offset, Data = UnsafeByteOperations.UnsafeWrap(s.Data), Done = s.Done,
                };
                break;
            case InstallSnapshotResponse r:
                env.SnapshotResponse = new SnapshotResponse { LastIncludedIndex = r.LastIncludedIndex, NextOffset = r.NextOffset, Done = r.Done };
                break;
            default:
                throw new ArgumentException($"Unknown message type {m.GetType().Name}");
        }
        return env;
    }

    public static RaftMessage FromProto(RaftEnvelope env) => env.BodyCase switch
    {
        RaftEnvelope.BodyOneofCase.VoteRequest => new RequestVote
        {
            From = env.From, To = env.To, Term = env.Term,
            LastLogIndex = env.VoteRequest.LastLogIndex, LastLogTerm = env.VoteRequest.LastLogTerm, PreVote = env.VoteRequest.PreVote,
        },
        RaftEnvelope.BodyOneofCase.VoteResponse => new RequestVoteResponse
        {
            From = env.From, To = env.To, Term = env.Term, Granted = env.VoteResponse.Granted, PreVote = env.VoteResponse.PreVote,
        },
        RaftEnvelope.BodyOneofCase.Append => new AppendEntries
        {
            From = env.From, To = env.To, Term = env.Term,
            PrevLogIndex = env.Append.PrevLogIndex, PrevLogTerm = env.Append.PrevLogTerm,
            Entries = env.Append.Entries.Select(e => new LogEntry(e.Index, e.Term, (EntryKind)e.Kind, e.Data.ToByteArray())).ToList(),
            LeaderCommit = env.Append.LeaderCommit, ReadSeq = env.Append.ReadSeq,
        },
        RaftEnvelope.BodyOneofCase.AppendResponse => new AppendEntriesResponse
        {
            From = env.From, To = env.To, Term = env.Term,
            Success = env.AppendResponse.Success, MatchIndex = env.AppendResponse.MatchIndex,
            ConflictIndex = env.AppendResponse.ConflictIndex, ReadSeq = env.AppendResponse.ReadSeq,
        },
        RaftEnvelope.BodyOneofCase.Snapshot => new InstallSnapshot
        {
            From = env.From, To = env.To, Term = env.Term,
            LastIncludedIndex = env.Snapshot.LastIncludedIndex, LastIncludedTerm = env.Snapshot.LastIncludedTerm,
            Offset = env.Snapshot.Offset, Data = env.Snapshot.Data.ToByteArray(), Done = env.Snapshot.Done,
        },
        RaftEnvelope.BodyOneofCase.SnapshotResponse => new InstallSnapshotResponse
        {
            From = env.From, To = env.To, Term = env.Term,
            LastIncludedIndex = env.SnapshotResponse.LastIncludedIndex, NextOffset = env.SnapshotResponse.NextOffset, Done = env.SnapshotResponse.Done,
        },
        _ => throw new InvalidDataException("Raft envelope has no body."),
    };

    public static int ApproximateSize(RaftMessage m) => m switch
    {
        AppendEntries a => 64 + a.Entries.Sum(e => e.Data.Length + 24),
        InstallSnapshot s => 64 + s.Data.Length,
        _ => 64,
    };
}

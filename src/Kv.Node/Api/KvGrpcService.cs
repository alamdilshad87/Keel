using Google.Protobuf;
using Grpc.Core;
using Kv.Node.Hosting;
using Kv.Raft.Server;
using Kv.Client.Protos;
using Kv.Raft.StateMachine;
using Microsoft.Extensions.Options;

namespace Kv.Node.Api;

/// <summary>gRPC client API. Non-leaders answer with <see cref="NotLeader"/> so the client can go to the leader.</summary>
internal sealed class KvGrpcService(RaftHost host, IOptions<NodeOptions> options) : KvService.KvServiceBase
{
    private readonly NodeOptions _options = options.Value;

    public override async Task<WriteReply> Put(PutRequest request, ServerCallContext context)
    {
        Validate(() =>
        {
            KvCommand.ValidateKey(request.Key.Span);
            KvCommand.ValidateValue(request.Value.Span);
        });
        var command = KvCommand.Put(request.Key.ToByteArray(), request.Value.ToByteArray(), request.ClientId, request.Seq, request.AckedSeq);
        return ToReply(await WriteWithTimeout(command, context));
    }

    public override async Task<WriteReply> Delete(DeleteRequest request, ServerCallContext context)
    {
        Validate(() => KvCommand.ValidateKey(request.Key.Span));
        var command = KvCommand.Delete(request.Key.ToByteArray(), request.ClientId, request.Seq, request.AckedSeq);
        return ToReply(await WriteWithTimeout(command, context));
    }

    public override async Task<GetReply> Get(GetRequest request, ServerCallContext context)
    {
        Validate(() => KvCommand.ValidateKey(request.Key.Span));
        byte[] key = request.Key.ToByteArray();
        if (request.Stale) return ValueReply(host.ReadLocal(key));

        using var timeout = Timeout(context);
        try
        {
            return await host.ReadAsync(key, timeout.Token) switch
            {
                ReadOutcome.Value v => ValueReply(v.Data),
                ReadOutcome.NotLeader n => new GetReply { NotLeader = NotLeaderReply(n.LeaderId) },
                _ => throw new InvalidOperationException(),
            };
        }
        catch (OperationCanceledException)
        {
            throw new RpcException(new Status(StatusCode.DeadlineExceeded, "Read was not confirmed in time."));
        }
    }

    public override Task<StatusReply> Status(StatusRequest request, ServerCallContext context)
    {
        var s = host.Status;
        var reply = new StatusReply
        {
            Id = s.Raft.Id, Role = s.Raft.Role.ToString(), Term = s.Raft.Term, LeaderId = s.Raft.LeaderId,
            CommitIndex = s.Raft.CommitIndex, AppliedIndex = s.Raft.AppliedIndex, LastIndex = s.Raft.LastIndex,
            SnapshotIndex = s.Raft.SnapshotIndex, SnapshotsTaken = s.SnapshotsTaken, SnapshotsInstalled = s.SnapshotsInstalled,
        };
        foreach (var p in s.Raft.Peers)
            reply.Peers.Add(new PeerProgress { Id = p.Id, Match = p.Match, Next = p.Next, State = p.State.ToString() });
        return Task.FromResult(reply);
    }

    private async Task<WriteOutcome> WriteWithTimeout(KvCommand command, ServerCallContext context)
    {
        using var timeout = Timeout(context);
        try
        {
            return await host.WriteAsync(command, timeout.Token);
        }
        catch (OperationCanceledException)
        {
            // Outcome unknown: it may still commit. Retrying with the same client id/seq is safe.
            throw new RpcException(new Status(StatusCode.DeadlineExceeded, "Write was not committed in time; retry with the same seq."));
        }
    }

    private CancellationTokenSource Timeout(ServerCallContext context)
    {
        var cts = CancellationTokenSource.CreateLinkedTokenSource(context.CancellationToken);
        cts.CancelAfter(_options.RequestTimeoutMs);
        return cts;
    }

    private WriteReply ToReply(WriteOutcome outcome) => outcome switch
    {
        WriteOutcome.Committed c => new WriteReply { Index = c.Index },
        WriteOutcome.NotLeader n => new WriteReply { NotLeader = NotLeaderReply(n.LeaderId) },
        _ => throw new InvalidOperationException(),
    };

    private NotLeader NotLeaderReply(int leaderId)
    {
        var peer = _options.Peer(leaderId);
        return new NotLeader { LeaderId = leaderId, LeaderGrpc = peer?.ClientGrpc ?? "", LeaderHttp = peer?.Http ?? "" };
    }

    private static GetReply ValueReply(byte[]? data) =>
        new() { Value = new Value { Found = data is not null, Data = data is null ? ByteString.Empty : UnsafeByteOperations.UnsafeWrap(data) } };

    private static void Validate(Action check)
    {
        try
        {
            check();
        }
        catch (ArgumentException ex)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, ex.Message));
        }
    }
}

using Grpc.Core;
using Kv.Node.Hosting;
using Kv.Node.Protos;

namespace Kv.Node.Transport;

/// <summary>Inbound side of the transport: hands each received message to the Raft loop.</summary>
internal sealed class RaftTransportService(RaftHost host) : RaftTransport.RaftTransportBase
{
    private static readonly DeliverAck Ack = new();

    public override Task<DeliverAck> Deliver(MessageBatch request, ServerCallContext context)
    {
        foreach (var envelope in request.Messages)
        {
            if (envelope.To != host.Id) continue; // misrouted
            host.Deliver(ProtoMapper.FromProto(envelope));
        }
        return Task.FromResult(Ack);
    }
}

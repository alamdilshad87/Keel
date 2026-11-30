namespace Kv.Node;

/// <summary>Bound from the "Node" configuration section (appsettings, env vars like Node__Id, or --Node:Id=1).</summary>
public sealed class NodeOptions
{
    public const string Section = "Node";

    public int Id { get; set; }

    /// <summary>Holds raft/ (log + hard state), state/ (the KV data) and snapshot.bin.</summary>
    public string DataDir { get; set; } = "data";

    public int TickMs { get; set; } = 50;

    public int ElectionTicks { get; set; } = 10;

    public int HeartbeatTicks { get; set; } = 2;

    /// <summary>Take a snapshot and compact the log once this many entries were applied since the last one.</summary>
    public long SnapshotThreshold { get; set; } = 10_000;

    public int SnapshotChunkBytes { get; set; } = 512 * 1024;

    public int RequestTimeoutMs { get; set; } = 5_000;

    /// <summary>
    /// Bind every interface even when this node's advertised URLs say localhost (e.g. in a container
    /// whose ports are published to the host). Otherwise localhost URLs bind loopback only.
    /// </summary>
    public bool ListenOnAllInterfaces { get; set; }

    public List<PeerOptions> Cluster { get; set; } = [];

    public PeerOptions Self => Peer(Id) ?? throw new InvalidOperationException($"Node {Id} is not in the cluster list.");

    public PeerOptions? Peer(int id) => Cluster.FirstOrDefault(p => p.Id == id);

    public void Validate()
    {
        if (Id <= 0) throw new InvalidOperationException("Node:Id must be a positive integer.");
        if (Cluster.Count == 0) throw new InvalidOperationException("Node:Cluster must list every member.");
        if (Cluster.Select(p => p.Id).Distinct().Count() != Cluster.Count) throw new InvalidOperationException("Duplicate node ids in Node:Cluster.");
        _ = Self;
        foreach (var p in Cluster)
        {
            if (!Uri.TryCreate(p.Grpc, UriKind.Absolute, out _) || !Uri.TryCreate(p.Http, UriKind.Absolute, out _))
                throw new InvalidOperationException($"Node {p.Id} needs absolute Grpc and Http URLs.");
        }
    }
}

public sealed class PeerOptions
{
    public int Id { get; set; }

    /// <summary>Address other nodes and clients use for gRPC (HTTP/2), e.g. http://node1:7001.</summary>
    public string Grpc { get; set; } = "";

    /// <summary>Address for the HTTP/JSON API (HTTP/1.1), e.g. http://node1:8001.</summary>
    public string Http { get; set; } = "";

    /// <summary>
    /// gRPC address clients should use when redirected to this node, if it differs from <see cref="Grpc"/>
    /// (in Docker, peers use http://node1:7001 while a client on the host needs http://localhost:7001).
    /// </summary>
    public string? PublicGrpc { get; set; }

    public string ClientGrpc => string.IsNullOrWhiteSpace(PublicGrpc) ? Grpc : PublicGrpc;
}

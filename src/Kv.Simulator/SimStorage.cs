using Kv.Raft;
using Kv.Raft.Server;

namespace Kv.Simulator;

/// <summary>
/// A node's simulated disk. It survives crashes (only the node's memory is lost); each Save is atomic,
/// modelling an fsynced write batch like the real RaftStorage.
/// </summary>
public sealed class SimStorage : IRaftStorage
{
    public HardState HardState { get; private set; }
    public Snapshot? Snapshot { get; private set; }
    public List<LogEntry> Log { get; } = [];

    public RaftInitialState Load(long appliedIndex) =>
        new(HardState, Snapshot, Log.ToList(), appliedIndex);

    public void Save(Ready ready)
    {
        if (ready.Snapshot is { } snapshot)
        {
            Snapshot = snapshot;
            Log.RemoveAll(e => e.Index <= snapshot.Index);
        }
        if (ready.EntriesFrom is long from)
        {
            Log.RemoveAll(e => e.Index >= from);
            Log.AddRange(ready.Entries);
        }
        if (ready.HardState is { } hs) HardState = hs;
    }

    public void SaveLocalSnapshot(Snapshot snapshot)
    {
        Snapshot = snapshot;
        Log.RemoveAll(e => e.Index <= snapshot.Index);
    }
}

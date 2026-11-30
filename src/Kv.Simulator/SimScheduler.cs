namespace Kv.Simulator;

/// <summary>
/// Discrete-event scheduler: simulated time only moves when the next event runs. Events at the same
/// time run in the order they were scheduled, so a run is a pure function of its seed.
/// </summary>
public sealed class SimScheduler
{
    private readonly PriorityQueue<Action, (long Time, long Seq)> _queue = new();
    private long _seq;

    /// <summary>Current simulated time in milliseconds.</summary>
    public long Now { get; private set; }

    public long EventsRun { get; private set; }

    public int Pending => _queue.Count;

    public void At(long time, Action action) => _queue.Enqueue(action, (Math.Max(time, Now), _seq++));

    public void After(long delay, Action action) => At(Now + Math.Max(0, delay), action);

    /// <summary>Runs every event scheduled up to and including <paramref name="time"/>, then sets the clock to it.</summary>
    public void RunUntil(long time)
    {
        while (_queue.TryPeek(out _, out var key) && key.Time <= time)
        {
            _queue.Dequeue()(); // dequeue before running: the action may schedule more work
            EventsRun++;
            Now = key.Time;
        }
        Now = Math.Max(Now, time);
    }

    /// <summary>Runs the next event (if any) and returns whether one ran.</summary>
    public bool Step()
    {
        if (!_queue.TryDequeue(out var action, out var key)) return false;
        Now = key.Time;
        action();
        EventsRun++;
        return true;
    }
}

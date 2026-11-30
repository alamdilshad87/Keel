namespace Kv.Simulator.Checking;

public sealed record CheckResult(bool Linearizable, bool Complete, string? FailingKey, IReadOnlyList<Operation> FailingHistory, long StatesExplored)
{
    public string Describe() => Linearizable
        ? $"linearizable ({StatesExplored} states explored{(Complete ? "" : ", search budget hit on some key")})"
        : $"NOT linearizable on key '{FailingKey}'. Operations around the first point where no valid order exists:\n  " + string.Join("\n  ", FailingHistory.OrderBy(o => o.Call));
}

/// <summary>
/// Checks that a concurrent history of register operations is linearizable: that there is one total
/// order of the operations, consistent with real time (if A returned before B was invoked, A comes
/// first), in which every read returns the latest preceding write.
/// <para>
/// Algorithm: Wing &amp; Gong's search with Lowe's memoization, the approach of Porcupine and Knossos.
/// Calls and returns form a doubly linked list in time order. The search repeatedly picks a pending
/// call to linearize next, applies it to the model, and backtracks when it meets the return of an
/// operation it has not linearized yet. Visited (set-of-linearized-ops, model-state) pairs are cached,
/// which collapses the factorial search to something practical. A key-value store is a set of
/// independent registers, so each key is checked on its own (P-compositionality).
/// </para>
/// Operations whose outcome is unknown (the client gave up) return at +∞: they may take effect at any
/// point after their call, or effectively never.
/// </summary>
public static class LinearizabilityChecker
{
    public static CheckResult Check(IEnumerable<Operation> history, long maxStatesPerKey = 5_000_000)
    {
        long explored = 0;
        bool complete = true;
        foreach (var group in history.GroupBy(o => o.Key).OrderBy(g => g.Key, StringComparer.Ordinal))
        {
            var ops = group.ToList();
            var (ok, states, finished) = CheckRegister(ops, maxStatesPerKey);
            explored += states;
            complete &= finished;
            if (!ok) return new CheckResult(false, true, group.Key, MinimalFailingWindow(ops), explored);
        }
        return new CheckResult(true, complete, null, [], explored);
    }

    /// <summary>
    /// Narrows a failing per-key history to the shortest failing prefix (by time) and returns the
    /// operations around where it breaks, which is what a human needs to see.
    /// Ops still running at the cut-off are kept as writes of unknown outcome; such reads are dropped.
    /// </summary>
    public static IReadOnlyList<Operation> MinimalFailingWindow(IReadOnlyList<Operation> keyHistory, int context = 12)
    {
        var times = keyHistory.Where(o => !o.OutcomeUnknown).Select(o => o.Return).Distinct().Order().ToList();
        List<Operation> Prefix(long t) => keyHistory
            .Where(o => o.Call <= t && (o.Return <= t || o.Kind != OpKind.Get))
            .Select(o => o.Return <= t ? o : o with { Return = long.MaxValue })
            .ToList();

        int lo = 0, hi = times.Count - 1;
        while (lo < hi)
        {
            int mid = (lo + hi) / 2;
            if (CheckRegister(Prefix(times[mid]), 5_000_000).Ok) lo = mid + 1;
            else hi = mid;
        }
        long breakAt = times.Count == 0 ? 0 : times[lo];
        var ordered = keyHistory.OrderBy(o => o.Call).ToList();
        int last = ordered.FindLastIndex(o => o.Call <= breakAt);
        return ordered.Skip(Math.Max(0, last - context)).Take(context + 2).ToList();
    }

    private sealed class Node
    {
        public Operation? Op;
        public int Index;       // position of the op in the per-key list (bit in the linearized set)
        public bool IsCall;
        public Node? Match;     // call <-> return
        public Node? Prev;
        public Node? Next;
    }

    /// <summary>Immutable bit set with value equality, for the memo cache.</summary>
    private sealed class Bits : IEquatable<Bits>
    {
        private readonly ulong[] _words;
        private readonly int _hash;

        public Bits(int size) : this(new ulong[(size + 63) / 64]) { }

        private Bits(ulong[] words)
        {
            _words = words;
            var h = new HashCode();
            foreach (ulong w in words) h.Add(w);
            _hash = h.ToHashCode();
        }

        public Bits With(int bit)
        {
            var copy = (ulong[])_words.Clone();
            copy[bit >> 6] |= 1UL << (bit & 63);
            return new Bits(copy);
        }

        public bool Equals(Bits? other) => other is not null && _hash == other._hash && _words.AsSpan().SequenceEqual(other._words);
        public override bool Equals(object? obj) => Equals(obj as Bits);
        public override int GetHashCode() => _hash;
    }

    private static (bool Ok, long States, bool Finished) CheckRegister(List<Operation> ops, long maxStates)
    {
        // Build the event list: calls and returns sorted by time. On a tie the call goes first, which
        // treats the two operations as concurrent (the permissive reading, so no false alarms).
        var events = new List<(long Time, int Order, Node Node)>();
        for (int i = 0; i < ops.Count; i++)
        {
            var call = new Node { Op = ops[i], Index = i, IsCall = true };
            var ret = new Node { Op = ops[i], Index = i, IsCall = false, Match = call };
            call.Match = ret;
            events.Add((ops[i].Call, 0, call));
            events.Add((ops[i].Return, 1, ret));
        }
        events.Sort((a, b) => a.Time != b.Time ? a.Time.CompareTo(b.Time) : a.Order != b.Order ? a.Order.CompareTo(b.Order) : a.Node.Index.CompareTo(b.Node.Index));

        var head = new Node();
        var tail = head;
        foreach (var (_, _, node) in events)
        {
            tail.Next = node;
            node.Prev = tail;
            tail = node;
        }

        // Register model: state is the current value (null = absent).
        static (bool Ok, string? Next) Step(string? state, Operation op) => op.Kind switch
        {
            OpKind.Put => (true, op.Input),
            OpKind.Delete => (true, null),
            _ => (op.Output == state, state),
        };

        var cache = new HashSet<(Bits, string?)>();
        var stack = new Stack<(Node Call, string? State, Bits Linearized)>();
        string? state = null;
        var linearized = new Bits(ops.Count);
        long states = 0;
        var entry = head.Next;

        while (head.Next is not null)
        {
            if (++states > maxStates) return (true, states, false); // out of budget: no verdict, don't fail
            if (entry is null) return (false, states, true); // defensive; unreachable for a well-formed list

            if (entry.IsCall)
            {
                var (ok, next) = Step(state, entry.Op!);
                if (ok)
                {
                    var withOp = linearized.With(entry.Index);
                    if (cache.Add((withOp, next)))
                    {
                        stack.Push((entry, state, linearized));
                        state = next;
                        linearized = withOp;
                        Lift(entry);
                        entry = head.Next;
                        continue;
                    }
                }
                entry = entry.Next;
            }
            else
            {
                // Reached the return of an op we haven't linearized: the last choice was wrong.
                if (stack.Count == 0) return (false, states, true);
                var (call, prevState, prevLinearized) = stack.Pop();
                state = prevState;
                linearized = prevLinearized;
                Unlift(call);
                entry = call.Next;
            }
        }
        return (true, states, true);
    }

    private static void Lift(Node call)
    {
        call.Prev!.Next = call.Next;
        if (call.Next is not null) call.Next.Prev = call.Prev;
        var ret = call.Match!;
        ret.Prev!.Next = ret.Next;
        if (ret.Next is not null) ret.Next.Prev = ret.Prev;
    }

    private static void Unlift(Node call)
    {
        var ret = call.Match!;
        ret.Prev!.Next = ret;
        if (ret.Next is not null) ret.Next.Prev = ret;
        call.Prev!.Next = call;
        if (call.Next is not null) call.Next.Prev = call;
    }
}

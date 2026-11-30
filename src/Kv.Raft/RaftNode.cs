namespace Kv.Raft;

/// <summary>
/// One Raft participant as a pure, deterministic state machine. It does no I/O and reads no clock:
/// the host calls <see cref="Tick"/> to advance logical time, <see cref="Step"/> to deliver a message,
/// <see cref="Propose"/> / <see cref="RequestRead"/> for client work, and collects the results with
/// <see cref="TakeReady"/>. Given the same inputs (and <see cref="RaftConfig.RandomSeed"/>) it always
/// makes the same decisions, which is what makes deterministic simulation testing possible.
/// <para>Implements the Raft paper (Ongaro &amp; Ousterhout 2014) plus, from the thesis: pre-vote,
/// check-quorum, ReadIndex reads, and chunked InstallSnapshot.</para>
/// </summary>
public sealed class RaftNode
{
    private sealed class Progress(long next)
    {
        public long Match;
        public long Next = next;
        public ReplicationState State = ReplicationState.Probe;
        public bool ProbeSent;
        public bool RecentActive;
        public long AckedReadSeq;
        public long SnapshotIndex;
        public long SnapshotOffset;
    }

    private sealed record PendingRead(long RequestId)
    {
        public long Index { get; set; } = -1;
        public long Seq { get; set; }
    }

    private sealed class IncomingSnapshot(long index, long term)
    {
        public readonly long Index = index;
        public readonly long Term = term;
        public readonly MemoryStream Data = new();
    }

    private readonly RaftConfig _config;
    private readonly int[] _peers;
    private readonly int _quorum;
    private readonly Random _random;
    private readonly RaftLog _log;
    private readonly Dictionary<int, Progress> _progress = [];
    private readonly Dictionary<int, bool> _votes = [];
    private readonly List<PendingRead> _pendingReads = [];

    private int _electionElapsed;
    private int _heartbeatElapsed;
    private int _randomizedElectionTimeout;
    private long _readSeq;
    private Snapshot? _snapshot;
    private IncomingSnapshot? _incoming;

    // Output accumulated until TakeReady.
    private readonly List<RaftMessage> _outbox = [];
    private readonly List<ReadState> _readStates = [];
    private readonly List<long> _droppedReads = [];
    private long? _unstableFrom;
    private Snapshot? _snapshotToInstall;
    private HardState _persistedHardState;

    public int Id { get; }
    public Role Role { get; private set; }
    public long Term { get; private set; }
    public int VotedFor { get; private set; }
    public int LeaderId { get; private set; }
    public long CommitIndex { get; private set; }

    /// <summary>Highest index handed to the host for applying (via <see cref="Ready.CommittedEntries"/> or a snapshot).</summary>
    public long AppliedIndex { get; private set; }

    public long LastIndex => _log.LastIndex;
    public long SnapshotIndex => _log.SnapshotIndex;

    public RaftNode(RaftConfig config, RaftInitialState? initial = null)
    {
        config.Validate();
        _config = config;
        Id = config.Id;
        _peers = config.Members.Where(m => m != config.Id).Order().ToArray();
        _quorum = config.Members.Count / 2 + 1;
        _random = new Random(config.RandomSeed ^ (config.Id * 7919));

        var hs = initial?.HardState ?? default;
        var snapshot = initial?.Snapshot;
        _log = new RaftLog(snapshot?.Index ?? 0, snapshot?.Term ?? 0);
        foreach (var e in initial?.Entries ?? []) _log.Append(e);
        _snapshot = snapshot;

        Term = hs.Term;
        VotedFor = hs.VotedFor;
        CommitIndex = Math.Clamp(hs.Commit, _log.SnapshotIndex, _log.LastIndex);
        AppliedIndex = Math.Clamp(initial?.AppliedIndex ?? 0, _log.SnapshotIndex, CommitIndex);
        _persistedHardState = hs;
        BecomeFollower(Term, 0);
    }

    // ================================================================== inputs

    /// <summary>Advances logical time by one tick.</summary>
    public void Tick()
    {
        if (Role == Role.Leader)
        {
            _heartbeatElapsed++;
            _electionElapsed++;
            if (_electionElapsed >= _config.ElectionTicks)
            {
                _electionElapsed = 0;
                if (_config.CheckQuorum && !QuorumRecentlyActive())
                {
                    BecomeFollower(Term, 0); // probably partitioned away from the majority
                    return;
                }
                foreach (var p in _progress.Values)
                {
                    // A peer silent for a whole election timeout is probably down: stop streaming entries
                    // at it and fall back to one probe per heartbeat (it then lands on the snapshot path
                    // once the entries it needs are compacted).
                    if (!p.RecentActive && p.State == ReplicationState.Replicate)
                    {
                        p.State = ReplicationState.Probe;
                        p.Next = p.Match + 1;
                        p.ProbeSent = false;
                    }
                    p.RecentActive = false;
                }
            }
            if (_heartbeatElapsed >= _config.HeartbeatTicks)
            {
                _heartbeatElapsed = 0;
                BroadcastHeartbeat();
            }
            return;
        }

        _electionElapsed++;
        if (_electionElapsed >= _randomizedElectionTimeout) Campaign();
    }

    /// <summary>Delivers one message from another node.</summary>
    public void Step(RaftMessage m)
    {
        if (m.To != Id || m.From == Id || !_config.Members.Contains(m.From)) return;

        if (m.Term > Term)
        {
            // Leader lease: while we hear from a live leader, ignore vote requests from a node that is
            // merely partitioned or restarted, so it can't depose a healthy leader (thesis §4.2.3).
            bool inLease = _config.CheckQuorum && LeaderId != 0 && _electionElapsed < _config.ElectionTicks;
            switch (m)
            {
                case RequestVote { PreVote: true }:
                    break; // pre-votes never change anyone's term
                case RequestVoteResponse { PreVote: true, Granted: true }:
                    break; // carries the term we asked about, not a newer one
                case RequestVote when inLease:
                    return;
                default:
                    BecomeFollower(m.Term, m is AppendEntries or InstallSnapshot ? m.From : 0);
                    break;
            }
        }
        else if (m.Term < Term)
        {
            switch (m)
            {
                case AppendEntries or InstallSnapshot:
                    // Tell a deposed leader about the newer term so it steps down.
                    Send(new AppendEntriesResponse { From = Id, To = m.From, Term = Term, Success = false });
                    break;
                case RequestVote { PreVote: true }:
                    Send(new RequestVoteResponse { From = Id, To = m.From, Term = Term, Granted = false, PreVote = true });
                    break;
            }
            return;
        }

        switch (m)
        {
            case RequestVote rv: HandleRequestVote(rv); break;
            case RequestVoteResponse r: HandleVoteResponse(r); break;
            case AppendEntries ae: HandleAppendEntries(ae); break;
            case AppendEntriesResponse r: HandleAppendResponse(r); break;
            case InstallSnapshot s: HandleInstallSnapshot(s); break;
            case InstallSnapshotResponse r: HandleSnapshotResponse(r); break;
        }
    }

    /// <summary>Appends a client command to the leader's log. It is applied once committed.</summary>
    public ProposeResult Propose(byte[] command)
    {
        ArgumentNullException.ThrowIfNull(command);
        if (Role != Role.Leader) return new ProposeResult.NotLeader(LeaderId);
        var entry = new LogEntry(_log.LastIndex + 1, Term, EntryKind.Command, command);
        AppendLocal(entry);
        foreach (int peer in _peers)
        {
            if (_progress[peer].State == ReplicationState.Replicate) SendAppend(peer);
        }
        MaybeCommit();
        return new ProposeResult.Accepted(entry.Index, entry.Term);
    }

    /// <summary>
    /// Starts a linearizable read (ReadIndex, thesis §6.4): the leader records its commit index, confirms
    /// with a heartbeat round that it is still leader, and then reports a <see cref="ReadState"/>. The
    /// host answers the read from its state machine once it has applied up to that index.
    /// </summary>
    public bool RequestRead(long requestId)
    {
        if (Role != Role.Leader) return false;
        _pendingReads.Add(new PendingRead(requestId));
        StartPendingReads();
        return true;
    }

    /// <summary>
    /// Called by the host after it snapshotted its state machine at <paramref name="snapshot"/>.Index
    /// (which must already be applied). Log entries up to there are discarded.
    /// </summary>
    public void CompactLog(Snapshot snapshot)
    {
        if (snapshot.Index > AppliedIndex) throw new InvalidOperationException("can only snapshot applied entries");
        if (snapshot.Index <= _log.SnapshotIndex) return;
        long term = _log.TermAt(snapshot.Index) ?? throw new InvalidOperationException("snapshot index not in log");
        if (term != snapshot.Term) throw new InvalidOperationException("snapshot term does not match the log");
        _log.CompactTo(snapshot.Index, snapshot.Term);
        _snapshot = snapshot;
    }

    // ================================================================== output

    public bool HasReady =>
        _outbox.Count > 0 || _unstableFrom is not null || _snapshotToInstall is not null ||
        CommitIndex > AppliedIndex || _readStates.Count > 0 || _droppedReads.Count > 0 ||
        CurrentHardState != _persistedHardState;

    /// <summary>Hands over (and clears) everything produced since the previous call. See <see cref="Ready"/> for the host's duties.</summary>
    public Ready TakeReady()
    {
        var hs = CurrentHardState;
        // Unpersisted entries that a snapshot has since covered don't need storing.
        long? entriesFrom = _unstableFrom is long u ? Math.Max(u, _log.SnapshotIndex + 1) : null;
        var ready = new Ready
        {
            HardState = hs != _persistedHardState ? hs : null,
            Snapshot = _snapshotToInstall,
            EntriesFrom = entriesFrom,
            Entries = entriesFrom is long from && from <= _log.LastIndex ? _log.Slice(from, _log.LastIndex) : [],
            Messages = [.. _outbox],
            CommittedEntries = CommitIndex > AppliedIndex ? _log.Slice(AppliedIndex + 1, CommitIndex) : [],
            ReadStates = [.. _readStates],
            DroppedReads = [.. _droppedReads],
        };

        _persistedHardState = hs;
        _unstableFrom = null;
        _snapshotToInstall = null;
        AppliedIndex = Math.Max(AppliedIndex, CommitIndex);
        _outbox.Clear();
        _readStates.Clear();
        _droppedReads.Clear();
        return ready;
    }

    public RaftStatus GetStatus() => new(
        Id, Role, Term, VotedFor, LeaderId, CommitIndex, AppliedIndex, _log.LastIndex, _log.LastTerm, _log.SnapshotIndex,
        Role == Role.Leader
            ? _peers.Select(p => new PeerStatus(p, _progress[p].Match, _progress[p].Next, _progress[p].State, _progress[p].RecentActive)).ToList()
            : []);

    /// <summary>Entry at <paramref name="index"/> if it is still in the log (not compacted).</summary>
    public LogEntry? TryGetEntry(long index) =>
        index > _log.SnapshotIndex && index <= _log.LastIndex ? _log.Get(index) : null;

    private HardState CurrentHardState => new(Term, VotedFor, CommitIndex);

    // ================================================================== role transitions

    private void BecomeFollower(long term, int leaderId)
    {
        bool wasLeader = Role == Role.Leader;
        if (term > Term)
        {
            Term = term;
            VotedFor = 0;
        }
        Role = Role.Follower;
        LeaderId = leaderId;
        ResetTimers();
        if (wasLeader) DropPendingReads();
        _progress.Clear();
    }

    private void Campaign()
    {
        if (_config.PreVote) BecomePreCandidate();
        else BecomeCandidate();
    }

    private void BecomePreCandidate()
    {
        Role = Role.PreCandidate;
        LeaderId = 0;
        ResetTimers();
        _votes.Clear();
        _votes[Id] = true;
        if (VoteOutcome() == true)
        {
            BecomeCandidate();
            return;
        }
        foreach (int peer in _peers)
        {
            Send(new RequestVote
            {
                From = Id, To = peer, Term = Term + 1, PreVote = true,
                LastLogIndex = _log.LastIndex, LastLogTerm = _log.LastTerm,
            });
        }
    }

    private void BecomeCandidate()
    {
        Term++;
        VotedFor = Id;
        Role = Role.Candidate;
        LeaderId = 0;
        ResetTimers();
        _votes.Clear();
        _votes[Id] = true;
        if (VoteOutcome() == true)
        {
            BecomeLeader();
            return;
        }
        foreach (int peer in _peers)
        {
            Send(new RequestVote
            {
                From = Id, To = peer, Term = Term,
                LastLogIndex = _log.LastIndex, LastLogTerm = _log.LastTerm,
            });
        }
    }

    private void BecomeLeader()
    {
        Role = Role.Leader;
        LeaderId = Id;
        ResetTimers();
        _progress.Clear();
        foreach (int peer in _peers) _progress[peer] = new Progress(_log.LastIndex + 1) { RecentActive = true };

        // Entries from earlier terms can only be committed indirectly, by committing one from this term
        // (paper §5.4.2). The no-op gets there right away, which ReadIndex also relies on.
        AppendLocal(LogEntry.NoOp(_log.LastIndex + 1, Term));
        foreach (int peer in _peers) SendAppend(peer);
        MaybeCommit();
    }

    private void ResetTimers()
    {
        _electionElapsed = 0;
        _heartbeatElapsed = 0;
        _randomizedElectionTimeout = _config.ElectionTicks + _random.Next(_config.ElectionTicks);
    }

    // ================================================================== elections

    private void HandleRequestVote(RequestVote m)
    {
        bool upToDate = m.LastLogTerm > _log.LastTerm || (m.LastLogTerm == _log.LastTerm && m.LastLogIndex >= _log.LastIndex);
        if (m.PreVote)
        {
            bool heardFromLeader = LeaderId != 0 && _electionElapsed < _config.ElectionTicks;
            bool grant = m.Term > Term && upToDate && !heardFromLeader;
            Send(new RequestVoteResponse { From = Id, To = m.From, Term = grant ? m.Term : Term, Granted = grant, PreVote = true });
            return;
        }

        bool canVote = VotedFor == m.From || (VotedFor == 0 && LeaderId == 0);
        bool granted = canVote && upToDate;
        if (granted)
        {
            VotedFor = m.From;
            _electionElapsed = 0; // granting a vote also defers our own candidacy
        }
        Send(new RequestVoteResponse { From = Id, To = m.From, Term = Term, Granted = granted });
    }

    private void HandleVoteResponse(RequestVoteResponse m)
    {
        if (m.PreVote ? Role != Role.PreCandidate : Role != Role.Candidate) return;
        if (m.PreVote && m.Term != Term + 1 && m.Granted) return; // reply to an older pre-vote round
        _votes.TryAdd(m.From, m.Granted);
        switch (VoteOutcome())
        {
            case true when m.PreVote: BecomeCandidate(); break;
            case true: BecomeLeader(); break;
            case false: BecomeFollower(Term, 0); break;
        }
    }

    /// <summary>true = won a quorum, false = lost (a quorum rejected), null = undecided.</summary>
    private bool? VoteOutcome()
    {
        int granted = _votes.Values.Count(v => v);
        int rejected = _votes.Count - granted;
        if (granted >= _quorum) return true;
        if (rejected >= _quorum) return false;
        return null;
    }

    // ================================================================== replication: follower side

    private void HandleAppendEntries(AppendEntries m)
    {
        if (Role != Role.Follower) BecomeFollower(Term, m.From);
        LeaderId = m.From;
        _electionElapsed = 0;

        long prev = m.PrevLogIndex;
        long prevTerm = m.PrevLogTerm;
        IReadOnlyList<LogEntry> entries = m.Entries;

        // Anything at or below our snapshot is already committed here (and so must match): skip it.
        if (prev < _log.SnapshotIndex)
        {
            entries = entries.Where(e => e.Index > _log.SnapshotIndex).ToList();
            prev = _log.SnapshotIndex;
            prevTerm = _log.SnapshotTerm;
        }

        long? localPrevTerm = _log.TermAt(prev);
        if (localPrevTerm != prevTerm)
        {
            // Consistency check failed (§5.3). Hint where to retry: past our end, or the start of the
            // conflicting term, so the leader skips a whole term per round trip.
            long hint = localPrevTerm is null ? _log.LastIndex + 1 : _log.FirstIndexOfTermAt(prev);
            hint = Math.Max(hint, CommitIndex + 1);
            Send(new AppendEntriesResponse { From = Id, To = m.From, Term = Term, Success = false, ConflictIndex = hint, ReadSeq = m.ReadSeq });
            return;
        }

        foreach (var entry in entries)
        {
            long? existing = _log.TermAt(entry.Index);
            if (existing == entry.Term) continue; // already have it (duplicate or reordered message)
            if (existing is not null)
            {
                if (entry.Index <= CommitIndex) throw new InvalidOperationException("Raft safety violated: leader overwrote a committed entry.");
                _log.TruncateFrom(entry.Index); // §5.3: delete the conflicting entry and all that follow
            }
            AppendLocal(entry);
        }

        long lastNew = prev + entries.Count;
        // Figure 2 says commitIndex = min(leaderCommit, last new entry). A delayed, reordered append
        // can carry a high leaderCommit but only a short prefix of entries, so that min can be below
        // our current commit index: never let it move backwards (found by the deterministic simulator).
        CommitIndex = Math.Max(CommitIndex, Math.Min(m.LeaderCommit, lastNew));
        Send(new AppendEntriesResponse { From = Id, To = m.From, Term = Term, Success = true, MatchIndex = lastNew, ReadSeq = m.ReadSeq });
    }

    private void HandleInstallSnapshot(InstallSnapshot m)
    {
        if (Role != Role.Follower) BecomeFollower(Term, m.From);
        LeaderId = m.From;
        _electionElapsed = 0;

        if (m.LastIncludedIndex <= CommitIndex)
        {
            _incoming = null; // we already have everything it covers
            SendSnapshotReply(m.From, m.LastIncludedIndex, m.Offset + m.Data.Length, done: true);
            return;
        }

        if (m.Offset == 0) _incoming = new IncomingSnapshot(m.LastIncludedIndex, m.LastIncludedTerm);
        if (_incoming is null || _incoming.Index != m.LastIncludedIndex || _incoming.Term != m.LastIncludedTerm || _incoming.Data.Length != m.Offset)
        {
            // Out-of-order or lost chunk: tell the leader where we are.
            long expected = _incoming is not null && _incoming.Index == m.LastIncludedIndex ? _incoming.Data.Length : 0;
            SendSnapshotReply(m.From, m.LastIncludedIndex, expected, done: false);
            return;
        }

        _incoming.Data.Write(m.Data);
        if (!m.Done)
        {
            SendSnapshotReply(m.From, m.LastIncludedIndex, _incoming.Data.Length, done: false);
            return;
        }

        var snapshot = new Snapshot(_incoming.Index, _incoming.Term, _incoming.Data.ToArray());
        _incoming = null;
        if (_log.TermAt(snapshot.Index) == snapshot.Term)
        {
            _log.CompactTo(snapshot.Index, snapshot.Term); // §7: keep entries that follow the snapshot
        }
        else
        {
            _log.ResetTo(snapshot.Index, snapshot.Term);
            _unstableFrom = snapshot.Index + 1; // host must drop every stored entry after the snapshot too
        }
        _snapshot = snapshot;
        _snapshotToInstall = snapshot;
        CommitIndex = snapshot.Index;
        AppliedIndex = snapshot.Index;
        SendSnapshotReply(m.From, snapshot.Index, snapshot.Data.Length, done: true);
    }

    private void SendSnapshotReply(int to, long index, long nextOffset, bool done) =>
        Send(new InstallSnapshotResponse { From = Id, To = to, Term = Term, LastIncludedIndex = index, NextOffset = nextOffset, Done = done });

    // ================================================================== replication: leader side

    private void HandleAppendResponse(AppendEntriesResponse m)
    {
        if (Role != Role.Leader || !_progress.TryGetValue(m.From, out var pr)) return;
        pr.RecentActive = true;
        pr.AckedReadSeq = Math.Max(pr.AckedReadSeq, m.ReadSeq);

        if (m.Success)
        {
            pr.Match = Math.Max(pr.Match, m.MatchIndex);
            pr.Next = Math.Max(pr.Next, pr.Match + 1);
            if (pr.State == ReplicationState.Probe) pr.State = ReplicationState.Replicate;
            pr.ProbeSent = false;
            if (MaybeCommit()) BroadcastAppend(); // spread the new commit index
            else if (pr.Next <= _log.LastIndex) SendAppend(m.From);
        }
        else if (pr.State != ReplicationState.Snapshot)
        {
            pr.Next = Math.Max(pr.Match + 1, Math.Min(m.ConflictIndex, _log.LastIndex + 1));
            pr.State = ReplicationState.Probe;
            pr.ProbeSent = false;
            SendAppend(m.From);
        }

        ConfirmReads();
    }

    private void HandleSnapshotResponse(InstallSnapshotResponse m)
    {
        if (Role != Role.Leader || !_progress.TryGetValue(m.From, out var pr)) return;
        pr.RecentActive = true;
        if (pr.State != ReplicationState.Snapshot || m.LastIncludedIndex != pr.SnapshotIndex)
        {
            if (m.Done && m.LastIncludedIndex > pr.Match) pr.Match = m.LastIncludedIndex;
            return;
        }

        if (m.Done)
        {
            pr.Match = Math.Max(pr.Match, m.LastIncludedIndex);
            pr.Next = pr.Match + 1;
            pr.State = ReplicationState.Probe;
            pr.ProbeSent = false;
            SendAppend(m.From);
        }
        else
        {
            pr.SnapshotOffset = m.NextOffset;
            SendSnapshotChunk(m.From, pr);
        }
    }

    private void SendAppend(int peer)
    {
        var pr = _progress[peer];
        if (pr.State == ReplicationState.Snapshot) return;
        if (pr.State == ReplicationState.Probe && pr.ProbeSent) return; // wait for the reply (or the next heartbeat)

        if (pr.Next <= _log.SnapshotIndex)
        {
            // The entries this follower needs were compacted: ship the snapshot instead.
            pr.State = ReplicationState.Snapshot;
            pr.SnapshotIndex = _snapshot!.Index;
            pr.SnapshotOffset = 0;
            SendSnapshotChunk(peer, pr);
            return;
        }

        long prev = pr.Next - 1;
        var entries = _log.Slice(pr.Next, _log.LastIndex, _config.MaxEntriesPerMessage);
        Send(new AppendEntries
        {
            From = Id, To = peer, Term = Term,
            PrevLogIndex = prev,
            PrevLogTerm = _log.TermAt(prev)!.Value,
            Entries = entries,
            LeaderCommit = CommitIndex,
            ReadSeq = _readSeq,
        });

        if (pr.State == ReplicationState.Replicate)
        {
            if (entries.Count > 0) pr.Next = entries[^1].Index + 1; // optimistic pipelining
        }
        else
        {
            pr.ProbeSent = true;
        }
    }

    private void SendSnapshotChunk(int peer, Progress pr)
    {
        var snapshot = _snapshot!;
        if (pr.SnapshotIndex != snapshot.Index)
        {
            pr.SnapshotIndex = snapshot.Index; // a newer snapshot replaced the one being sent: restart
            pr.SnapshotOffset = 0;
        }
        long offset = Math.Min(pr.SnapshotOffset, snapshot.Data.Length);
        int length = (int)Math.Min(_config.SnapshotChunkBytes, snapshot.Data.Length - offset);
        Send(new InstallSnapshot
        {
            From = Id, To = peer, Term = Term,
            LastIncludedIndex = snapshot.Index,
            LastIncludedTerm = snapshot.Term,
            Offset = offset,
            Data = snapshot.Data.AsSpan((int)offset, length).ToArray(),
            Done = offset + length == snapshot.Data.Length,
        });
    }

    private void BroadcastAppend()
    {
        foreach (int peer in _peers) SendAppend(peer);
    }

    private void BroadcastHeartbeat()
    {
        foreach (int peer in _peers)
        {
            var pr = _progress[peer];
            if (pr.State == ReplicationState.Snapshot)
            {
                SendSnapshotChunk(peer, pr); // re-send in case a chunk was lost
                continue;
            }
            pr.ProbeSent = false;
            SendAppend(peer);
        }
    }

    /// <summary>Advances the commit index to the highest index stored on a quorum, if it is from this term (§5.4.2).</summary>
    private bool MaybeCommit()
    {
        var matches = _peers.Select(p => _progress[p].Match).Append(_log.LastIndex).OrderDescending().ToArray();
        long candidate = matches[_quorum - 1];
        if (candidate <= CommitIndex || _log.TermAt(candidate) != Term) return false;
        CommitIndex = candidate;
        StartPendingReads();
        return true;
    }

    private bool QuorumRecentlyActive() => 1 + _progress.Values.Count(p => p.RecentActive) >= _quorum;

    private void AppendLocal(LogEntry entry)
    {
        _log.Append(entry);
        _unstableFrom = Math.Min(_unstableFrom ?? long.MaxValue, entry.Index);
    }

    // ================================================================== ReadIndex

    private void StartPendingReads()
    {
        if (Role != Role.Leader || _pendingReads.All(r => r.Seq != 0)) return;
        if (_log.TermAt(CommitIndex) != Term) return; // wait until this term's no-op commits

        long seq = ++_readSeq;
        foreach (var read in _pendingReads.Where(r => r.Seq == 0))
        {
            read.Index = CommitIndex;
            read.Seq = seq;
        }
        if (_peers.Length == 0)
        {
            ConfirmReads();
            return;
        }
        foreach (int peer in _peers)
        {
            var pr = _progress[peer];
            if (pr.State == ReplicationState.Snapshot) continue;
            // A bare heartbeat carrying the read round; replies count even if the log check fails,
            // because any reply at our term proves no newer leader exists yet.
            Send(new AppendEntries
            {
                From = Id, To = peer, Term = Term,
                PrevLogIndex = pr.Match,
                PrevLogTerm = _log.TermAt(pr.Match) ?? 0,
                Entries = [],
                LeaderCommit = Math.Min(CommitIndex, pr.Match),
                ReadSeq = seq,
            });
        }
    }

    private void ConfirmReads()
    {
        for (int i = 0; i < _pendingReads.Count; i++)
        {
            var read = _pendingReads[i];
            if (read.Seq == 0) continue;
            int acks = 1 + _peers.Count(p => _progress[p].AckedReadSeq >= read.Seq);
            if (acks < _quorum) continue;
            _readStates.Add(new ReadState(read.RequestId, read.Index));
            _pendingReads.RemoveAt(i--);
        }
    }

    private void DropPendingReads()
    {
        _droppedReads.AddRange(_pendingReads.Select(r => r.RequestId));
        _pendingReads.Clear();
    }

    private void Send(RaftMessage m) => _outbox.Add(m);
}

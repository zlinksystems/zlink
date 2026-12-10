using Zlink.NetworkSync.Wire;

namespace Zlink.NetworkSync.Server;

/// <summary>Owns the visibility and accumulated priority of one recipient's objects.</summary>
internal sealed class SnapshotObjectSelector
{
    private readonly Dictionary<NetworkSyncObjectId, Score> _scores = [];
    private readonly List<NetworkSyncObjectId> _exits = [];
    private readonly PriorityQueue<Candidate, (bool Existing, double NegativePoints, uint Id)> _ranked = new();

    public IReadOnlyList<NetworkSyncObjectId> Update<TObject>(
        Dictionary<NetworkSyncObjectId, CapturedObject<TObject>> captured,
        Dictionary<NetworkSyncObjectId, float>? interest,
        List<Candidate> candidates,
        bool select)
    {
        _exits.Clear();
        foreach (var (id, _) in _scores)
        {
            if (interest is null ? !captured.ContainsKey(id) : !interest.ContainsKey(id))
                _exits.Add(id);
        }
        foreach (var id in _exits)
            _scores.Remove(id);

        if (interest is null)
        {
            foreach (var (id, item) in captured)
                Observe(id, item, 1, candidates, select);
        }
        else
        {
            foreach (var (id, weight) in interest)
                Observe(id, captured[id], weight, candidates, select);
        }
        return _exits;
    }

    private void Observe<TObject>(NetworkSyncObjectId id, CapturedObject<TObject> item, float weight,
        List<Candidate> candidates, bool select)
    {
        if (!_scores.TryGetValue(id, out var score))
        {
            score = new Score();
            _scores.Add(id, score);
        }
        score.Total += (double)item.Priority * weight;
        if (select)
            candidates.Add(new Candidate(new SnapshotRecord(id.Value, item.Encoded), score, score.Total));
    }

    internal sealed class Score
    {
        public double Total;
        public bool IsNew = true;
    }

    public PriorityQueue<Candidate, (bool Existing, double NegativePoints, uint Id)> Rank(List<Candidate> candidates)
    {
        _ranked.Clear();
        _ranked.EnqueueRange(candidates.Select(static item => (item, (!item.Score.IsNew, -item.Points, item.Record.Id))));
        return _ranked;
    }

    internal readonly record struct Candidate(SnapshotRecord Record, Score Score, double Points)
    {
        // The completion belongs to the same score entry even when visibility has since changed.
        public void Complete()
        {
            Score.Total -= Points;
            Score.IsNew = false;
        }
    }
}

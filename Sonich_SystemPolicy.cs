using System;
using System.Collections.Generic;
using System.Linq;
using SPS.Abstractions;

namespace SPS.Student;

public sealed class Sonich_SystemPolicy : ISystemPolicy
{
    private readonly Dictionary<long, RequestInfo> _activeRequests = new();
    private readonly Dictionary<long, HashSet<long>> _failedEndpointsByRequest = new();
    private readonly Dictionary<long, long> _lastEndpointByRequest = new();
    private readonly Dictionary<string, KeyStats> _keyStats = new();
    private readonly Dictionary<long, EndpointTracker> _endpoints = new();
    private readonly Dictionary<long, JobTracker> _jobs = new();

    private readonly AdaptiveRequestPolicy _rpcPolicy;
    private SystemSettings? _settings;
    private TimeSpan _now = TimeSpan.Zero;

    // Быстрые метрики спроса (без длинного хвоста после окончания пиковых фаз)
    private DecayingRate _profitableGenWorkFast = new(2.5);
    private DecayingRate _profitableGenWorkMed = new(6.0);
    private DecayingRate _apiCallRateFast = new(2.5);
    private DecayingRate _apiRevenueRate = new(6.0);
    private DecayingRate _uncachedPreviewRevRate = new(6.0);
    private DecayingRate _genRevenueRate = new(8.0);

    // Наблюдаемые средние по системе
    private double _ewmaApiLatencySec = 0.05;
    private double _ewmaMetadataFetchSec = 0.025;
    private double _ewmaPreviewFetchSec = 0.08;
    private double _ewmaGenRevenue = 3.0;
    private double _ewmaGenWorkSec = 3.0;
    private double _ewmaGenActualDurationSec = 3.0;
    private double _ewmaMetadataMaxAgeSec = 2.0;
    private double _ewmaPreviewMaxAgeSec = 5.0;

    // Состояние автоскейлинга и наблюдаемых сбоев API
    private TimeSpan? _lastApiFaultAt;
    private TimeSpan? _workerFleetOverprovisionedSince;

    public IRequestPolicy RpcPolicy => _rpcPolicy;

    public Sonich_SystemPolicy()
    {
        _rpcPolicy = new AdaptiveRequestPolicy(this);
    }

    public TimeSpan? GetProcessingBudget(RequestInfo request, Random random)
    {
        AdvanceNow(request.CreatedAt);
        _activeRequests[request.Id] = request;

        switch (request.Kind)
        {
            case RequestKind.Metadata:
                if (request.MaxDataAge.TotalSeconds > 0.05)
                    _ewmaMetadataMaxAgeSec = 0.9 * _ewmaMetadataMaxAgeSec + 0.1 * request.MaxDataAge.TotalSeconds;
                return TimeSpan.FromMilliseconds(1550);

            case RequestKind.Preview:
                if (request.MaxDataAge.TotalSeconds > 0.05)
                    _ewmaPreviewMaxAgeSec = 0.9 * _ewmaPreviewMaxAgeSec + 0.1 * request.MaxDataAge.TotalSeconds;
                return TimeSpan.FromMilliseconds(3050);

            case RequestKind.Generate:
                double work = Math.Max(0.1, request.EstimatedWorkSeconds);
                double rev = (double)request.Revenue;
                _ewmaGenRevenue = 0.88 * _ewmaGenRevenue + 0.12 * rev;
                _ewmaGenWorkSec = 0.88 * _ewmaGenWorkSec + 0.12 * work;

                if (IsGenerateEconomicallyViable(rev, work, GetFleetNominalWorkerSpeed(), strictFactor: 0.95))
                {
                    _profitableGenWorkFast.Add(work, _now);
                    _profitableGenWorkMed.Add(work, _now);
                    _genRevenueRate.Add(rev, _now);
                }
                return TimeSpan.FromSeconds(60.5);

            default:
                return null;
        }
    }

    public CacheReadDecision OnCacheRead(CacheReadContext context, Random random)
    {
        AdvanceNow(context.Now);
        var req = context.Request;
        _activeRequests[req.Id] = req;

        var stats = GetOrCreateKeyStats(req.ResourceKey, context.Now);
        stats.RecordAccess(req, context.Now);

        // 1. Выдаём запись из кэша, если она не истекла и удовлетворяет свежести этого клиента
        if (context.Entry is { } entry && entry.ExpiresAt > context.Now)
        {
            var dataAge = context.Now - entry.SourceObservedAt;
            if (dataAge <= req.MaxDataAge)
                return CacheReadDecision.ServeCached();
        }

        // 2. Request Coalescing: присоединяемся к самой свежей и не зависшей активной загрузке
        if (context.PendingFetches.Count > 0)
        {
            double typicalFetchSec = req.Kind == RequestKind.Metadata
                ? _ewmaMetadataFetchSec
                : _ewmaPreviewFetchSec;

            double maxJoinAgeSec = Math.Min(
                req.MaxDataAge.TotalSeconds * 0.72,
                Math.Max(0.15, typicalFetchSec * 2.5));

            FetchInfo? bestFetch = null;
            foreach (var fetch in context.PendingFetches)
            {
                double fetchAgeSec = (context.Now - fetch.StartedAt).TotalSeconds;
                if (fetchAgeSec < 0.0 || fetchAgeSec > maxJoinAgeSec)
                    continue;

                if (bestFetch == null ||
                    fetch.StartedAt > bestFetch.StartedAt ||
                    (fetch.StartedAt == bestFetch.StartedAt && fetch.WaitingCustomers > bestFetch.WaitingCustomers))
                {
                    bestFetch = fetch;
                }
            }

            if (bestFetch != null)
                return CacheReadDecision.JoinFetch(bestFetch.Id);
        }

        return CacheReadDecision.StartFetch();
    }

    public CacheWriteDecision OnCacheFill(CacheFillContext context, Random random)
    {
        AdvanceNow(context.Now);
        var value = context.Value;

        if (value.SizeBytes <= 0 || context.CapacityBytes <= 0 || value.SizeBytes > context.CapacityBytes)
            return CacheWriteDecision.Skip();

        var stats = GetOrCreateKeyStats(value.Key, context.Now);
        double currentAgeSec = Math.Max(0.0, (context.Now - value.SourceObservedAt).TotalSeconds);

        double defaultMaxAge = stats.LastKind == RequestKind.Preview ? _ewmaPreviewMaxAgeSec : _ewmaMetadataMaxAgeSec;
        double maxUsefulAgeSec = Math.Max(stats.GetMaxUsefulAgeSeconds(), defaultMaxAge * 0.8);
        double remainingUsefulSec = maxUsefulAgeSec - currentAgeSec;

        if (remainingUsefulSec <= 0.08)
            return CacheWriteDecision.Skip();

        double ttlSec = Math.Clamp(remainingUsefulSec * 1.15, 0.25, 300.0);
        var ttl = TimeSpan.FromSeconds(ttlSec);

        long usedBytes = 0;
        var candidates = new List<(CacheEntryInfo Entry, double Density, double Utility)>(context.Entries.Count);

        foreach (var entry in context.Entries)
        {
            if (entry.Key == value.Key)
                continue;

            usedBytes += entry.SizeBytes;
            double utility = ComputeEntryUtility(entry, context.Now, out double density);
            candidates.Add((entry, density, utility));
        }

        long deficit = usedBytes + value.SizeBytes - context.CapacityBytes;
        if (deficit <= 0)
            return CacheWriteDecision.Retain(ttl);

        candidates.Sort((a, b) => a.Density.CompareTo(b.Density));

        var evictions = new List<string>();
        long freedBytes = 0;
        double evictedUtility = 0.0;

        foreach (var c in candidates)
        {
            evictions.Add(c.Entry.Key);
            freedBytes += c.Entry.SizeBytes;
            evictedUtility += c.Utility;
            if (freedBytes >= deficit)
                break;
        }

        if (freedBytes < deficit)
            return CacheWriteDecision.Skip();

        double newUtility = ComputeNewValueUtility(stats, context.Now, remainingUsefulSec);
        if (evictedUtility > 1e-6 && newUtility * 1.10 < evictedUtility)
            return CacheWriteDecision.Skip();

        return CacheWriteDecision.Retain(ttl, evictions.ToArray());
    }

    public EndpointSelectionDecision? SelectEndpoint(RoutingContext context, Random random)
    {
        AdvanceNow(context.Now);
        var req = context.Request;
        _activeRequests[req.Id] = req;

        if (context.Attempt == 1)
        {
            _apiCallRateFast.Add(1.0, context.Now);
            _apiRevenueRate.Add((double)req.Revenue, context.Now);
            if (req.Kind == RequestKind.Preview)
                _uncachedPreviewRevRate.Add((double)req.Revenue, context.Now);
        }

        double ageSec = (context.Now - req.CreatedAt).TotalSeconds;

        if (req.Kind == RequestKind.Preview && ageSec > 2.90)
            return EndpointSelectionDecision.Reject();

        if (req.Kind == RequestKind.Generate)
        {
            double estWork = Math.Max(0.1, req.EstimatedWorkSeconds);
            double nominalSpeed = GetFleetNominalWorkerSpeed();
            double effSpeed = Math.Max(nominalSpeed * 0.5, GetFleetEffectiveWorkerSpeed());
            double estDuration = estWork / effSpeed;

            if (ageSec + estDuration > 59.0)
                return EndpointSelectionDecision.Reject();

            if (!IsGenerateEconomicallyViable((double)req.Revenue, estWork, nominalSpeed, strictFactor: 0.95))
                return EndpointSelectionDecision.Reject();
        }

        if (context.Endpoints.Count == 0)
            return null;

        _failedEndpointsByRequest.TryGetValue(req.Id, out var failedForReq);
        int queueLimit = _settings?.Api.QueueLimit ?? 32;

        EndpointInfo? best = null;
        double bestScore = double.MaxValue;
        int bestOutstanding = int.MaxValue;
        int bestSlots = 1;

        foreach (var ep in context.Endpoints)
        {
            if (ep.State != InstanceState.Ready || ep.Mode == EndpointMode.BlockTraffic)
                continue;

            var tracker = GetOrCreateEndpoint(ep.Id, ep.Role, context.Now);
            tracker.UpdateFromEndpointInfo(ep, context.Now);

            if (queueLimit > 0 && ep.OutstandingCalls >= queueLimit)
                continue;

            double effSlots = Math.Max(0.5, ep.Slots * Math.Max(0.1, ep.Speed));
            double hiddenWork = tracker.GetDecayedHiddenWork(context.Now, _ewmaApiLatencySec);
            double totalLoad = ep.OutstandingCalls + hiddenWork;

            double baseLat = Math.Max(0.01, tracker.EwmaLatencySec);
            double queueFactor = 1.0 + Math.Max(0.0, totalLoad - effSlots + 1.0) / effSlots;
            double expectedLat = baseLat * queueFactor;

            double probeModePenalty = ep.Mode == EndpointMode.Probe ? 2.0 : 0.0;
            double errorPenalty = tracker.RecentErrorRate * 3.0;
            double deadPenalty = tracker.ConfirmedDead ? 20.0 : 0.0;
            double retryPenalty = failedForReq != null && failedForReq.Contains(ep.Id) ? 50.0 : 0.0;
            double tieBreaker = random.NextDouble() * 0.002;

            double score = expectedLat + (totalLoad / effSlots) * 0.08 + probeModePenalty + errorPenalty + deadPenalty + retryPenalty + tieBreaker;
            if (score < bestScore)
            {
                bestScore = score;
                best = ep;
                bestOutstanding = ep.OutstandingCalls;
                bestSlots = Math.Max(1, ep.Slots);
            }
        }

        if (best == null)
            return null;

        if (req.Kind == RequestKind.Preview && queueLimit > 0)
        {
            int reserveHeadroom = Math.Max(2, bestSlots);
            bool queueNearFull = bestOutstanding >= Math.Max(1, queueLimit - reserveHeadroom);
            bool highValueFlowActive = _genRevenueRate.GetValue(context.Now) > _uncachedPreviewRevRate.GetValue(context.Now) * 0.5
                                       && _ewmaGenRevenue > (double)req.Revenue * 2.0;

            if (queueNearFull && highValueFlowActive)
                return null;
        }

        return EndpointSelectionDecision.Assign(best.Id);
    }

    public EndpointDecision ReviewEndpoint(EndpointContext context, Random random)
    {
        AdvanceNow(context.Now);
        var ep = context.Endpoint;
        var tracker = GetOrCreateEndpoint(ep.Id, ep.Role, context.Now);
        tracker.UpdateFromEndpointInfo(ep, context.Now);

        if (ep.State is InstanceState.Draining or InstanceState.Stopped)
            return EndpointDecision.Block();

        // Обрабатываем самую свежую завершённую пробу
        CallResultInfo? latestProbe = null;
        for (int i = context.RecentResults.Count - 1; i >= 0; i--)
        {
            if (context.RecentResults[i].IsProbe)
            {
                latestProbe = context.RecentResults[i];
                break;
            }
        }

        if (latestProbe != null && (!tracker.LastProcessedProbeTime.HasValue || latestProbe.Time > tracker.LastProcessedProbeTime.Value))
        {
            tracker.LastProcessedProbeTime = latestProbe.Time;
            if (latestProbe.Outcome is RequestOutcome.Success or RequestOutcome.Rejected)
            {
                tracker.MarkHealthyByProbe(context.Now);
                return EndpointDecision.Allow();
            }

            if (latestProbe.Outcome is RequestOutcome.Timeout or RequestOutcome.Unavailable)
            {
                tracker.MarkDead(context.Now);
                if (ep.Role == InstanceRole.Api) _lastApiFaultAt = context.Now;
                return EndpointDecision.Block();
            }
        }

        if (ep.ProbeOutstanding)
            return EndpointDecision.Probe();

        return ep.Role == InstanceRole.Api
            ? ReviewApiEndpoint(context, tracker)
            : ReviewWorkerEndpoint(context, tracker);
    }

    private EndpointDecision ReviewApiEndpoint(EndpointContext context, EndpointTracker tracker)
    {
        var ep = context.Endpoint;
        double probeTimeoutSec = Math.Max(0.1, _settings?.ProbeTimeout.TotalSeconds ?? 0.25);

        if (ep.Mode != EndpointMode.AllowTraffic)
        {
            if (!tracker.ConfirmedDead &&
                tracker.LastHealthyProbeAt.HasValue &&
                (!tracker.ConfirmedDeadAt.HasValue || tracker.LastHealthyProbeAt.Value >= tracker.ConfirmedDeadAt.Value))
            {
                return EndpointDecision.Allow();
            }

            double cooldown = Math.Clamp(probeTimeoutSec * 1.4 + tracker.ConsecutiveProbeFailures * 0.2, 0.30, 1.6);
            if (SecondsSince(tracker.LastProbeAttemptAt, context.Now) >= cooldown)
            {
                tracker.LastProbeAttemptAt = context.Now;
                return EndpointDecision.Probe();
            }
            return EndpointDecision.Block();
        }

        var windowStart = context.Now - TimeSpan.FromSeconds(3.0);
        if (tracker.RecoveredAt.HasValue && tracker.RecoveredAt.Value > windowStart)
            windowStart = tracker.RecoveredAt.Value;

        int consecutiveUnavailable = 0;
        int consecutiveHardFailures = 0;
        bool countingUnavail = true;
        bool countingHard = true;
        int totalCalls = 0;
        int hardFailures = 0;

        for (int i = context.RecentResults.Count - 1; i >= 0; i--)
        {
            var r = context.RecentResults[i];
            if (r.Time < windowStart || r.IsProbe)
                continue;
            if (r.Outcome is RequestOutcome.PolicyRejected or RequestOutcome.Stale)
                continue;

            bool isUnavailable = r.Outcome == RequestOutcome.Unavailable;
            bool isHardFailure = r.Outcome is RequestOutcome.Unavailable or RequestOutcome.Timeout;

            if (countingUnavail && isUnavailable) consecutiveUnavailable++;
            else countingUnavail = false;

            if (countingHard && isHardFailure) consecutiveHardFailures++;
            else countingHard = false;

            totalCalls++;
            if (isHardFailure) hardFailures++;
        }

        if (consecutiveUnavailable >= 2)
        {
            tracker.MarkDead(context.Now);
            _lastApiFaultAt = context.Now;
            return EndpointDecision.Block();
        }

        bool recentlyProvenAlive = SecondsSince(tracker.LastHealthyProbeAt, context.Now) < Math.Max(1.5, probeTimeoutSec * 5.0);
        int hardThreshold = HasOtherHealthyApi(ep.Id) ? 3 : 4;

        bool suspicious =
            consecutiveUnavailable == 1 ||
            consecutiveHardFailures >= hardThreshold ||
            (totalCalls >= 5 && (double)hardFailures / totalCalls >= 0.75);

        if (suspicious && !recentlyProvenAlive && SecondsSince(tracker.LastProbeAttemptAt, context.Now) >= Math.Max(0.4, probeTimeoutSec * 1.6))
        {
            tracker.LastProbeAttemptAt = context.Now;
            return EndpointDecision.Probe();
        }

        return EndpointDecision.Allow();
    }

    private EndpointDecision ReviewWorkerEndpoint(EndpointContext context, EndpointTracker tracker)
    {
        var ep = context.Endpoint;
        double hbIntervalSec = Math.Max(0.1, _settings?.HeartbeatInterval.TotalSeconds ?? 0.5);
        double probeTimeoutSec = Math.Max(0.1, _settings?.ProbeTimeout.TotalSeconds ?? 0.25);

        if (ep.Mode != EndpointMode.AllowTraffic)
        {
            var blockRef = tracker.ConfirmedDeadAt ?? tracker.BlockedModeSince;
            bool hbRecovered = ep.LastHeartbeat.HasValue && (!blockRef.HasValue || ep.LastHeartbeat.Value > blockRef.Value);
            bool probeRecovered = !tracker.ConfirmedDead &&
                                  tracker.LastHealthyProbeAt.HasValue &&
                                  (!blockRef.HasValue || tracker.LastHealthyProbeAt.Value >= blockRef.Value);

            if (hbRecovered)
            {
                tracker.MarkHealthyByHeartbeat(context.Now);
                return EndpointDecision.Allow();
            }

            if (probeRecovered)
                return EndpointDecision.Allow();

            double cooldown = Math.Clamp(probeTimeoutSec * 1.6 + tracker.ConsecutiveProbeFailures * 0.25, 0.35, 1.8);
            if (SecondsSince(tracker.LastProbeAttemptAt, context.Now) >= cooldown)
            {
                tracker.LastProbeAttemptAt = context.Now;
                return EndpointDecision.Probe();
            }
            return EndpointDecision.Block();
        }

        var lastHb = ep.LastHeartbeat ?? tracker.LastHeartbeatAt ?? tracker.ReadyAt ?? TimeSpan.Zero;
        double hbSilenceSec = (context.Now - lastHb).TotalSeconds;

        double probePeriod = Math.Max(0.6, hbIntervalSec * 2.0);
        if (hbSilenceSec > hbIntervalSec * 2.5 && SecondsSince(tracker.LastProbeAttemptAt, context.Now) >= probePeriod)
        {
            tracker.LastProbeAttemptAt = context.Now;
            return EndpointDecision.Probe();
        }

        return EndpointDecision.Allow();
    }

    public JobAssignmentDecision? SelectJobAssignment(JobSchedulingContext context, Random random)
    {
        AdvanceNow(context.Now);
        if (context.QueuedJobs.Count == 0)
            return null;

        double hbIntervalSec = Math.Max(0.1, _settings?.HeartbeatInterval.TotalSeconds ?? 0.5);

        EndpointInfo? bestWorker = null;
        double bestWorkerSpeed = -1.0;

        foreach (var w in context.AvailableWorkers)
        {
            if (w.State != InstanceState.Ready || w.Mode == EndpointMode.BlockTraffic)
                continue;

            var tracker = GetOrCreateEndpoint(w.Id, InstanceRole.Worker, context.Now);
            tracker.UpdateFromEndpointInfo(w, context.Now);

            if (tracker.ConfirmedDead)
                continue;

            var lastHb = w.LastHeartbeat ?? tracker.LastHeartbeatAt ?? tracker.ReadyAt ?? TimeSpan.Zero;
            double hbSilence = (context.Now - lastHb).TotalSeconds;
            bool probeConfirmedRecently = SecondsSince(tracker.LastHealthyProbeAt, context.Now) < hbIntervalSec * 4.0;
            bool suspect = hbSilence > hbIntervalSec * 3.0 && !probeConfirmedRecently;

            double effSpeed = Math.Max(0.05, w.Speed * tracker.ObservedSpeedFactor) * (suspect ? 0.25 : 1.0);
            if (effSpeed > bestWorkerSpeed)
            {
                bestWorkerSpeed = effSpeed;
                bestWorker = w;
            }
        }

        double refSpeed = bestWorker != null
            ? Math.Max(0.1, bestWorkerSpeed)
            : GetFleetEffectiveWorkerSpeed();

        double avgDelayDelta = Math.Clamp(_ewmaGenActualDurationSec, 0.5, 10.0);

        JobInfo? bestJob = null;
        double bestScore = -1.0;
        double bestJobEstDuration = 0.0;

        foreach (var job in context.QueuedJobs)
        {
            var req = job.Request;
            double ageSec = (context.Now - req.CreatedAt).TotalSeconds;
            double estDuration = Math.Max(0.15, req.EstimatedWorkSeconds / refSpeed) + 0.1;
            double finishAge = ageSec + estDuration;

            if (finishAge > 58.5)
                return JobAssignmentDecision.Reject(job.Id);

            double survivalNow = EstimateGenerateSurvival(finishAge);
            double expectedRevenue = (double)req.Revenue * survivalNow;

            // Строгий экономический фильтр: ожидаемая выручка должна покрывать маржинальную стоимость слота воркера
            if (!IsExpectedRevenueViable(expectedRevenue, estDuration, strictFactor: 1.0))
                return JobAssignmentDecision.Reject(job.Id);

            if (bestWorker == null)
                continue;

            double survivalLater = EstimateGenerateSurvival(finishAge + avgDelayDelta);
            double baseRate = expectedRevenue / estDuration;
            double delayLossRate = (double)req.Revenue * Math.Max(0.0, survivalNow - survivalLater) / estDuration;

            double score = baseRate + 1.5 * delayLossRate;
            if (score > bestScore)
            {
                bestScore = score;
                bestJob = job;
                bestJobEstDuration = estDuration;
            }
        }

        if (bestWorker == null || bestJob == null)
            return null;

        double fleetBestSpeed = GetBestHealthyWorkerSpeed();
        if (fleetBestSpeed > bestWorkerSpeed * 2.2)
        {
            double minFastWait = EstimateSoonestFastWorkerFreeSec(context.Now, fleetBestSpeed * 0.7);
            double fastDuration = bestJob.Request.EstimatedWorkSeconds / Math.Max(0.2, fleetBestSpeed);
            if (minFastWait + fastDuration < bestJobEstDuration * 0.75)
                return null;
        }

        return JobAssignmentDecision.Assign(bestJob.Id, bestWorker.Id);
    }

    public JobRecoveryDecision ReviewJob(JobRecoveryContext context, Random random)
    {
        AdvanceNow(context.Now);
        var job = context.Job;
        double hbIntervalSec = Math.Max(0.1, _settings?.HeartbeatInterval.TotalSeconds ?? 0.5);
        double probeTimeoutSec = Math.Max(0.1, _settings?.ProbeTimeout.TotalSeconds ?? 0.25);

        EndpointTracker? worker = null;
        if (job.WorkerId is long workerId && _endpoints.TryGetValue(workerId, out var w))
        {
            worker = w;

            if (worker.State == InstanceState.Stopped)
                return JobRecoveryDecision.RequeueAfter(TimeSpan.Zero);

            var lastJobActivity = job.LastHeartbeat ?? job.AssignedAt ?? TimeSpan.Zero;
            if (worker.ConfirmedDead && worker.ConfirmedDeadAt.HasValue && worker.ConfirmedDeadAt.Value > lastJobActivity)
                return JobRecoveryDecision.RequeueAfter(TimeSpan.Zero);
        }

        var lastSignal = job.LastHeartbeat ?? job.AssignedAt ?? context.Now;
        double silenceSec = (context.Now - lastSignal).TotalSeconds;

        bool recentlyConfirmedAlive = worker != null &&
            SecondsSince(worker.LastHealthyProbeAt, context.Now) < Math.Max(2.0, hbIntervalSec * 4.0);

        double hardSilenceLimit = Math.Max(2.0, hbIntervalSec * 4.5 + probeTimeoutSec);
        if (silenceSec >= hardSilenceLimit && !recentlyConfirmedAlive)
            return JobRecoveryDecision.RequeueAfter(TimeSpan.Zero);

        if (job.AssignedAt.HasValue && job.Attempt < 3)
        {
            double runningSec = (context.Now - job.AssignedAt.Value).TotalSeconds;
            double nominalSpeed = Math.Max(0.2, worker?.LastKnownSpeed ?? (_settings?.Worker.Speed ?? 1.0));
            double expectedRun = Math.Max(0.5, job.Request.EstimatedWorkSeconds / nominalSpeed);

            if (runningSec > Math.Max(12.0, expectedRun * 4.5) && HasOtherFasterHealthyWorker(job.WorkerId, nominalSpeed * 0.5))
                return JobRecoveryDecision.RequeueAfter(TimeSpan.Zero);
        }

        return JobRecoveryDecision.KeepWaiting();
    }

    public CapacityPlan ReviewCapacity(CapacityContext context, Random random)
    {
        AdvanceNow(context.Now);
        var s = context.Settings;
        _settings = s;

        var activeApis = new List<EndpointInfo>();
        var activeWorkers = new List<EndpointInfo>();
        int healthyReadyApis = 0;
        int startingApis = 0;
        int healthyReadyWorkers = 0;
        int startingWorkers = 0;
        int busyWorkers = 0;

        foreach (var inst in context.Instances)
        {
            var tracker = GetOrCreateEndpoint(inst.Id, inst.Role, context.Now);
            tracker.UpdateFromEndpointInfo(inst, context.Now);

            if (inst.State is not (InstanceState.Starting or InstanceState.Ready))
                continue;

            if (inst.Role == InstanceRole.Api)
            {
                activeApis.Add(inst);
                if (inst.State == InstanceState.Starting) startingApis++;
                else if (inst.Mode == EndpointMode.AllowTraffic && !tracker.ConfirmedDead) healthyReadyApis++;
            }
            else
            {
                activeWorkers.Add(inst);
                if (inst.State == InstanceState.Starting) startingWorkers++;
                else if (inst.Mode == EndpointMode.AllowTraffic && !tracker.ConfirmedDead) healthyReadyWorkers++;

                if (inst.AssignedJobs > 0) busyWorkers++;
            }
        }

        double workerStartupSec = Math.Max(0.5, s.Worker.StartupDelay.TotalSeconds);
        double apiStartupSec = Math.Max(0.5, s.Api.StartupDelay.TotalSeconds);
        bool inWarmup = context.Now.TotalSeconds < 2.0;

        // --- 1. Спрос и масштабирование воркеров (быстрый разгон + ски-рентал на простой) ---
        double workerCap = Math.Max(0.1, s.Worker.Slots * s.Worker.Speed);
        double workRateFast = _profitableGenWorkFast.GetValue(context.Now);
        double workRateMed = _profitableGenWorkMed.GetValue(context.Now);

        double queuedViableWorkSec = 0.0;
        int queuedViableCount = 0;
        double maxQueuedAgeSec = 0.0;

        foreach (var job in context.QueuedJobs)
        {
            double age = (context.Now - job.Request.CreatedAt).TotalSeconds;
            double estDur = job.Request.EstimatedWorkSeconds / workerCap;
            double finishAge = age + estDur;
            if (finishAge < 56.0 &&
                IsExpectedRevenueViable((double)job.Request.Revenue * EstimateGenerateSurvival(finishAge), estDur, 1.0))
            {
                queuedViableWorkSec += job.Request.EstimatedWorkSeconds;
                queuedViableCount++;
                if (age > maxQueuedAgeSec) maxQueuedAgeSec = age;
            }
        }

        double runningRemainingWorkSec = EstimateRunningRemainingWork(context.Now);
        double avgGenRevPerWorkSec = _ewmaGenRevenue / Math.Max(0.2, _ewmaGenWorkSec);
        double workerUnitCostPerSec = (double)s.Worker.PricePerSecond;
        double workerMarginalProfitPerSec = avgGenRevPerWorkSec * workerCap - workerUnitCostPerSec;

        int rawTargetWorkers;
        if (s.MaximumWorkers == 0 || (workerMarginalProfitPerSec <= 0.0 && queuedViableCount == 0))
        {
            rawTargetWorkers = 0;
        }
        else
        {
            // Для удержания в спокойном режиме не закладываем лишний буфер (терпение Generate >= 15с)
            double steadyRate = queuedViableCount > 0
                ? Math.Max(workRateFast, workRateMed)
                : workRateFast;
            double flowNeed = steadyRate / (workerCap * 0.96);

            // На росте очереди разгоняемся быстро, ориентируясь на StartupDelay
            double clearHorizonSec = Math.Clamp(6.5 - maxQueuedAgeSec * 0.4, Math.Max(2.5, workerStartupSec * 1.15), 6.5);
            double backlogNeed = queuedViableCount > 0
                ? (runningRemainingWorkSec + queuedViableWorkSec) / (workerCap * clearHorizonSec)
                : 0.0;

            double desiredFloat = Math.Max(flowNeed, backlogNeed);
            rawTargetWorkers = (int)Math.Ceiling(desiredFloat - 0.08);

            // Прогнозная защита от ложных запусков на одиночный всплеск
            if (rawTargetWorkers > activeWorkers.Count)
            {
                double projectedWorkAtBoot = runningRemainingWorkSec + queuedViableWorkSec + workRateFast * workerStartupSec;
                double existingCapacityAtBoot = (healthyReadyWorkers + startingWorkers * 0.5) * workerCap * workerStartupSec;
                bool backlogSurvivesBoot = projectedWorkAtBoot > existingCapacityAtBoot + workerCap * 0.35;

                if (!backlogSurvivesBoot && flowNeed <= activeWorkers.Count)
                    rawTargetWorkers = activeWorkers.Count;
            }

            if (rawTargetWorkers == 0 && (queuedViableCount > 0 || busyWorkers > 0 || workRateFast > workerCap * 0.12))
                rawTargetWorkers = 1;

            rawTargetWorkers = Math.Clamp(rawTargetWorkers, 0, s.MaximumWorkers);
        }

        // Отбираем кандидатов на вывод по индивидуальному времени простоя (без сброса общего таймера)
        double workerIdleHoldSec = Math.Clamp(workerStartupSec * 1.1, 2.0, 6.0);
        var retireWorkerCandidates = new List<EndpointInfo>();

        int desiredWorkers;
        if (rawTargetWorkers >= activeWorkers.Count)
        {
            desiredWorkers = rawTargetWorkers;
            _workerFleetOverprovisionedSince = null;
        }
        else if (inWarmup || queuedViableCount > 0)
        {
            desiredWorkers = activeWorkers.Count;
            _workerFleetOverprovisionedSince = null;
        }
        else
        {
            _workerFleetOverprovisionedSince ??= context.Now;
            double fleetOverSec = SecondsSince(_workerFleetOverprovisionedSince, context.Now);
            int maxToRetire = activeWorkers.Count - rawTargetWorkers;

            var eligibleToRetire = activeWorkers
                .Where(w =>
                {
                    var tr = GetOrCreateEndpoint(w.Id, InstanceRole.Worker, context.Now);
                    if (tr.ConfirmedDead || w.Mode == EndpointMode.BlockTraffic)
                        return true;
                    if (w.State == InstanceState.Starting)
                        return fleetOverSec >= 2.0;
                    if (w.AssignedJobs > 0)
                        return false;

                    double idleSec = SecondsSince(tr.IdleSince, context.Now);
                    bool individuallyIdleLongEnough = idleSec >= workerIdleHoldSec;
                    bool fleetIdleLongEnough = fleetOverSec >= workerIdleHoldSec * 1.3 && idleSec >= Math.Min(1.2, workerStartupSec * 0.4);
                    return individuallyIdleLongEnough || fleetIdleLongEnough;
                })
                .OrderByDescending(w => IsInstanceUnhealthy(w, context.Now) ? 1 : 0)
                .ThenBy(w => w.State == InstanceState.Starting ? 0 : 1)
                .ThenByDescending(w => SecondsSince(GetOrCreateEndpoint(w.Id, InstanceRole.Worker, context.Now).IdleSince, context.Now))
                .ThenBy(w => w.Speed * GetOrCreateEndpoint(w.Id, InstanceRole.Worker, context.Now).ObservedSpeedFactor)
                .Take(maxToRetire)
                .ToList();

            retireWorkerCandidates.AddRange(eligibleToRetire);
            desiredWorkers = activeWorkers.Count - eligibleToRetire.Count;
        }

        // --- 2. Спрос и адаптивное резервирование API ---
        double apiCap = Math.Max(0.5, s.Api.Slots * s.Api.Speed);
        double apiRate = _apiCallRateFast.GetValue(context.Now);
        double apiRevPerSec = _apiRevenueRate.GetValue(context.Now);
        double uncachedPreviewRevPerSec = _uncachedPreviewRevRate.GetValue(context.Now);
        double apiPricePerSec = (double)s.Api.PricePerSecond;

        double steadyConcurrency = apiRate * Math.Max(0.03, _ewmaApiLatencySec);
        double pendingExtra = Math.Max(0, context.PendingCalls - Math.Max(1, healthyReadyApis) * s.Api.Slots) * 0.25;
        int loadApis = (int)Math.Ceiling((steadyConcurrency + pendingExtra) / (apiCap * 0.55));

        bool anyTrafficOrActiveWork =
            apiRate > 0.04 ||
            context.PendingCalls > 0 ||
            busyWorkers > 0 ||
            queuedViableCount > 0 ||
            inWarmup;

        if (loadApis == 0 && anyTrafficOrActiveWork)
            loadApis = 1;
        loadApis = Math.Clamp(loadApis, 0, s.MaximumApis);

        // Резервный 2-й API (N+1) включаем только при наблюдаемой нестабильности API или высокой выручке Preview
        bool recentApiFault = SecondsSince(_lastApiFaultAt, context.Now) < 45.0;
        bool highPreviewOutageCost = uncachedPreviewRevPerSec * (apiStartupSec + 0.5) > apiPricePerSec * 16.0;
        int targetApis = loadApis;

        if (s.MaximumApis >= 2 && targetApis == 1 && (recentApiFault && apiRevPerSec > apiPricePerSec * 4.0 || highPreviewOutageCost))
            targetApis = 2;

        // Если все готовые API сломаны и нет запускающихся — срочно запускаем 1 замену
        if (healthyReadyApis == 0 && startingApis == 0 && activeApis.Count > 0 &&
            activeApis.Count < s.MaximumApis && (apiRate > 0.05 || context.PendingCalls > 0))
        {
            targetApis = Math.Max(targetApis, activeApis.Count + 1);
        }

        double apiIdleHoldSec = Math.Clamp(apiStartupSec * 1.6, 2.5, 6.0);
        var retireApiCandidates = new List<EndpointInfo>();
        int desiredApis;

        if (targetApis >= activeApis.Count)
        {
            desiredApis = targetApis;
        }
        else if (inWarmup || context.PendingCalls > 0)
        {
            desiredApis = activeApis.Count;
        }
        else
        {
            int maxToRetire = activeApis.Count - targetApis;
            var eligibleApis = activeApis
                .Where(a =>
                {
                    var tr = GetOrCreateEndpoint(a.Id, InstanceRole.Api, context.Now);
                    if (tr.ConfirmedDead || a.Mode == EndpointMode.BlockTraffic)
                        return true;
                    if (a.State == InstanceState.Starting)
                        return true;
                    // Лишний API при отсутствии очереди можно вывести, если он простаивает или нагрузка низка
                    return a.OutstandingCalls == 0 && SecondsSince(tr.IdleSince, context.Now) >= apiIdleHoldSec;
                })
                .OrderByDescending(a => IsInstanceUnhealthy(a, context.Now) ? 1 : 0)
                .ThenBy(a => a.OutstandingCalls)
                .ThenByDescending(a => SecondsSince(GetOrCreateEndpoint(a.Id, InstanceRole.Api, context.Now).IdleSince, context.Now))
                .ThenByDescending(a => GetOrCreateEndpoint(a.Id, InstanceRole.Api, context.Now).EwmaLatencySec)
                .Take(maxToRetire)
                .ToList();

            retireApiCandidates.AddRange(eligibleApis);
            desiredApis = activeApis.Count - eligibleApis.Count;
        }

        // --- 3. Балансировка ComputeUnitLimit ---
        desiredApis = Math.Clamp(desiredApis, 0, s.MaximumApis);
        desiredWorkers = Math.Clamp(desiredWorkers, 0, s.MaximumWorkers);

        int apiCu = Math.Max(0, s.Api.ComputeUnits);
        int workerCu = Math.Max(0, s.Worker.ComputeUnits);

        if (desiredApis * apiCu + desiredWorkers * workerCu > s.ComputeUnitLimit)
        {
            int allocApis = 0;
            int allocWorkers = 0;
            int remainingCu = s.ComputeUnitLimit;

            int essentialApis = Math.Min(desiredApis, Math.Max(loadApis, (desiredApis > 0 || desiredWorkers > 0) ? 1 : 0));
            while (allocApis < essentialApis && apiCu <= remainingCu)
            {
                allocApis++;
                remainingCu -= apiCu;
            }

            while (allocWorkers < desiredWorkers && workerCu <= remainingCu)
            {
                allocWorkers++;
                remainingCu -= workerCu;
            }

            while (allocApis < desiredApis && apiCu <= remainingCu)
            {
                allocApis++;
                remainingCu -= apiCu;
            }

            desiredApis = allocApis;
            desiredWorkers = allocWorkers;
        }

        // --- 4. Финальный список RetireInstanceIds ---
        var retireSet = new HashSet<long>();
        double deadReplaceApiSec = Math.Max(4.5, apiStartupSec * 2.5);
        double deadReplaceWorkerSec = Math.Max(6.0, workerStartupSec * 2.0);

        if (desiredApis < activeApis.Count)
        {
            int needRetire = activeApis.Count - desiredApis;
            foreach (var a in retireApiCandidates.Take(needRetire))
                retireSet.Add(a.Id);

            if (retireSet.Count < needRetire)
            {
                var extra = activeApis
                    .Where(a => !retireSet.Contains(a.Id))
                    .OrderByDescending(a => IsInstanceUnhealthy(a, context.Now) ? 1 : 0)
                    .ThenBy(a => a.OutstandingCalls)
                    .ThenBy(a => a.State == InstanceState.Starting ? 0 : 1)
                    .Take(needRetire - retireSet.Count);
                foreach (var a in extra) retireSet.Add(a.Id);
            }
        }
        else
        {
            foreach (var a in activeApis)
            {
                if (a.State == InstanceState.Ready && IsStuckUnhealthyFor(a, context.Now, deadReplaceApiSec))
                    retireSet.Add(a.Id);
            }
        }

        if (desiredWorkers < activeWorkers.Count)
        {
            int needRetire = activeWorkers.Count - desiredWorkers;
            int added = 0;
            foreach (var w in retireWorkerCandidates.Take(needRetire))
            {
                if (retireSet.Add(w.Id)) added++;
            }

            if (added < needRetire)
            {
                var extra = activeWorkers
                    .Where(w => !retireSet.Contains(w.Id))
                    .OrderByDescending(w => IsInstanceUnhealthy(w, context.Now) ? 1 : 0)
                    .ThenBy(w => w.AssignedJobs)
                    .ThenBy(w => w.State == InstanceState.Starting ? 0 : 1)
                    .Take(needRetire - added);
                foreach (var w in extra) retireSet.Add(w.Id);
            }
        }
        else
        {
            foreach (var w in activeWorkers)
            {
                if (w.State == InstanceState.Ready && IsStuckUnhealthyFor(w, context.Now, deadReplaceWorkerSec))
                    retireSet.Add(w.Id);
            }
        }

        return new CapacityPlan(desiredApis, desiredWorkers, retireSet.Count > 0 ? retireSet.ToArray() : null);
    }

    public void Observe(SystemObservation observation)
    {
        AdvanceNow(observation.Now);

        switch (observation.Kind)
        {
            case ObservationKind.SimulationStarted:
                if (observation.Settings != null)
                    _settings = observation.Settings;
                break;

            case ObservationKind.RpcAttemptStarted:
                if (observation.RequestId is long startReqId && observation.EndpointId is long startEpId)
                    _lastEndpointByRequest[startReqId] = startEpId;
                break;

            case ObservationKind.RpcAttemptCompleted:
                if (observation.EndpointId is long epId && observation.Outcome is RequestOutcome outcome)
                {
                    var ep = GetOrCreateEndpoint(epId, InstanceRole.Api, observation.Now);
                    ep.RecordCallOutcome(outcome, observation.Elapsed, observation.Now);

                    if (outcome == RequestOutcome.Success && observation.Elapsed is TimeSpan el)
                    {
                        _ewmaApiLatencySec = 0.88 * _ewmaApiLatencySec + 0.12 * el.TotalSeconds;
                    }
                    else if (outcome is RequestOutcome.Timeout or RequestOutcome.Unavailable or RequestOutcome.Rejected
                             && observation.RequestId is long failReqId)
                    {
                        if (outcome == RequestOutcome.Unavailable)
                            _lastApiFaultAt = observation.Now;

                        if (!_failedEndpointsByRequest.TryGetValue(failReqId, out var set))
                        {
                            set = new HashSet<long>();
                            _failedEndpointsByRequest[failReqId] = set;
                        }
                        set.Add(epId);
                    }
                }
                break;

            case ObservationKind.ProbeCompleted:
                if (observation.EndpointId is long probeEpId && observation.Outcome is RequestOutcome probeOutcome)
                {
                    var ep = GetOrCreateEndpoint(probeEpId, role: null, observation.Now);
                    if (probeOutcome is RequestOutcome.Success or RequestOutcome.Rejected)
                    {
                        ep.MarkHealthyByProbe(observation.Now);
                    }
                    else if (probeOutcome is RequestOutcome.Timeout or RequestOutcome.Unavailable)
                    {
                        ep.MarkDead(observation.Now);
                        if (ep.Role == InstanceRole.Api)
                            _lastApiFaultAt = observation.Now;
                    }
                }
                break;

            case ObservationKind.WorkerHeartbeatReceived:
                if (observation.EndpointId is long hbWorkerId)
                {
                    var ep = GetOrCreateEndpoint(hbWorkerId, InstanceRole.Worker, observation.Now);
                    ep.LastHeartbeatAt = observation.Now;
                    if (ep.ConfirmedDead && (!ep.ConfirmedDeadAt.HasValue || observation.Now > ep.ConfirmedDeadAt.Value))
                        ep.MarkHealthyByHeartbeat(observation.Now);
                }
                break;

            case ObservationKind.JobAssigned:
                if (observation.JobId is long jId && observation.EndpointId is long wId)
                {
                    double estWork = _ewmaGenWorkSec;
                    if (observation.RequestId is long rId && _activeRequests.TryGetValue(rId, out var rInfo))
                        estWork = rInfo.EstimatedWorkSeconds;

                    var wEp = GetOrCreateEndpoint(wId, InstanceRole.Worker, observation.Now);
                    wEp.IdleSince = null;
                    _jobs[jId] = new JobTracker(wId, observation.Now, estWork);
                }
                break;

            case ObservationKind.JobRequeued:
                if (observation.JobId is long rqId)
                    _jobs.Remove(rqId);
                break;

            case ObservationKind.JobCompleted:
                if (observation.JobId is long doneId && _jobs.TryGetValue(doneId, out var jt))
                {
                    double actualSec = (observation.Now - jt.AssignedAt).TotalSeconds;
                    if (actualSec > 0.05)
                    {
                        _ewmaGenActualDurationSec = 0.85 * _ewmaGenActualDurationSec + 0.15 * actualSec;
                        if (jt.EstimatedWorkSec > 0.05)
                        {
                            var workerEp = GetOrCreateEndpoint(jt.WorkerId, InstanceRole.Worker, observation.Now);
                            double nominalSpeed = Math.Max(0.1, workerEp.LastKnownSpeed);
                            double expectedSec = jt.EstimatedWorkSec / nominalSpeed;
                            double factor = Math.Clamp(expectedSec / actualSec, 0.15, 2.5);
                            workerEp.ObservedSpeedFactor = 0.78 * workerEp.ObservedSpeedFactor + 0.22 * factor;
                        }
                    }
                    _jobs.Remove(doneId);
                }
                break;

            case ObservationKind.FetchCompleted:
                if (observation.Outcome == RequestOutcome.Success &&
                    observation.Elapsed is TimeSpan fetchEl &&
                    observation.Key != null &&
                    _keyStats.TryGetValue(observation.Key, out var ks))
                {
                    ks.EwmaFetchSec = 0.8 * ks.EwmaFetchSec + 0.2 * fetchEl.TotalSeconds;
                    if (ks.LastKind == RequestKind.Metadata)
                        _ewmaMetadataFetchSec = 0.88 * _ewmaMetadataFetchSec + 0.12 * fetchEl.TotalSeconds;
                    else if (ks.LastKind == RequestKind.Preview)
                        _ewmaPreviewFetchSec = 0.88 * _ewmaPreviewFetchSec + 0.12 * fetchEl.TotalSeconds;
                }
                break;

            case ObservationKind.InstanceStarting:
                if (observation.EndpointId is long startInstId)
                {
                    var ep = GetOrCreateEndpoint(startInstId, role: null, observation.Now);
                    ep.State = InstanceState.Starting;
                    ep.IdleSince = null;
                }
                break;

            case ObservationKind.InstanceReady:
                if (observation.EndpointId is long readyInstId)
                {
                    var ep = GetOrCreateEndpoint(readyInstId, role: null, observation.Now);
                    ep.State = InstanceState.Ready;
                    ep.ReadyAt = observation.Now;
                    ep.IdleSince = observation.Now;
                    ep.MarkHealthyByHeartbeat(observation.Now);
                }
                break;

            case ObservationKind.InstanceDraining:
                if (observation.EndpointId is long drainInstId && _endpoints.TryGetValue(drainInstId, out var drainEp))
                    drainEp.State = InstanceState.Draining;
                break;

            case ObservationKind.InstanceStopped:
                if (observation.EndpointId is long stopInstId && _endpoints.TryGetValue(stopInstId, out var stopEp))
                    stopEp.State = InstanceState.Stopped;
                break;

            case ObservationKind.RequestSucceeded:
            case ObservationKind.RequestFailed:
                if (observation.RequestId is long finId)
                {
                    _activeRequests.Remove(finId);
                    _failedEndpointsByRequest.Remove(finId);
                    _lastEndpointByRequest.Remove(finId);
                }
                break;
        }
    }

    // --- Вспомогательные методы ---

    private void AdvanceNow(TimeSpan t)
    {
        if (t > _now) _now = t;
    }

    private static double SecondsSince(TimeSpan? past, TimeSpan now) =>
        past.HasValue ? (now - past.Value).TotalSeconds : double.PositiveInfinity;

    private bool TryGetRequest(long requestId, out RequestInfo? request) =>
        _activeRequests.TryGetValue(requestId, out request);

    private bool IsInstanceUnhealthy(EndpointInfo inst, TimeSpan now)
    {
        var tr = GetOrCreateEndpoint(inst.Id, inst.Role, now);
        return tr.ConfirmedDead || inst.Mode == EndpointMode.BlockTraffic;
    }

    private bool IsStuckUnhealthyFor(EndpointInfo inst, TimeSpan now, double thresholdSec)
    {
        var tr = GetOrCreateEndpoint(inst.Id, inst.Role, now);
        if (tr.ConfirmedDead && tr.BlockedSince.HasValue && SecondsSince(tr.BlockedSince, now) >= thresholdSec)
            return true;
        if (inst.Mode == EndpointMode.BlockTraffic && tr.BlockedModeSince.HasValue && SecondsSince(tr.BlockedModeSince, now) >= thresholdSec)
            return true;
        return false;
    }

    private bool IsGenerateEconomicallyViable(double revenue, double workSec, double workerSpeed, double strictFactor = 0.95)
    {
        double estDuration = Math.Max(0.1, workSec / Math.Max(0.15, workerSpeed));
        return IsExpectedRevenueViable(revenue, estDuration, strictFactor);
    }

    private bool IsExpectedRevenueViable(double expectedRevenue, double estDurationSec, double strictFactor)
    {
        if (_settings == null) return expectedRevenue > 0.0;
        double slotCostPerSec = (double)_settings.Worker.PricePerSecond / Math.Max(1, _settings.Worker.Slots);
        if (slotCostPerSec <= 0.0) return expectedRevenue > 0.0;
        return expectedRevenue >= estDurationSec * slotCostPerSec * strictFactor;
    }

    private double GetFleetNominalWorkerSpeed() =>
        Math.Max(0.1, _settings?.Worker.Speed ?? 1.0);

    private double GetFleetEffectiveWorkerSpeed()
    {
        double sum = 0.0;
        int count = 0;
        foreach (var ep in _endpoints.Values)
        {
            if (ep.Role == InstanceRole.Worker && ep.State == InstanceState.Ready && !ep.ConfirmedDead)
            {
                sum += Math.Max(0.1, ep.LastKnownSpeed * ep.ObservedSpeedFactor);
                count++;
            }
        }
        return count > 0 ? sum / count : GetFleetNominalWorkerSpeed();
    }

    private double GetBestHealthyWorkerSpeed()
    {
        double best = 0.0;
        foreach (var ep in _endpoints.Values)
        {
            if (ep.Role == InstanceRole.Worker && ep.State == InstanceState.Ready && !ep.ConfirmedDead)
            {
                double eff = Math.Max(0.1, ep.LastKnownSpeed * ep.ObservedSpeedFactor);
                if (eff > best) best = eff;
            }
        }
        return best > 0.0 ? best : GetFleetNominalWorkerSpeed();
    }

    private double EstimateRunningRemainingWork(TimeSpan now)
    {
        double total = 0.0;
        foreach (var jt in _jobs.Values)
        {
            double effSpeed = GetFleetNominalWorkerSpeed();
            if (_endpoints.TryGetValue(jt.WorkerId, out var w))
            {
                if (w.ConfirmedDead || w.State == InstanceState.Stopped)
                {
                    total += jt.EstimatedWorkSec;
                    continue;
                }
                effSpeed = Math.Max(0.15, w.LastKnownSpeed * w.ObservedSpeedFactor);
            }

            double doneWork = Math.Max(0.0, (now - jt.AssignedAt).TotalSeconds) * effSpeed;
            total += Math.Max(0.2, jt.EstimatedWorkSec - doneWork);
        }
        return total;
    }

    private double EstimateSoonestFastWorkerFreeSec(TimeSpan now, double minSpeed)
    {
        double soonest = double.PositiveInfinity;
        foreach (var jt in _jobs.Values)
        {
            if (!_endpoints.TryGetValue(jt.WorkerId, out var w)) continue;
            if (w.State != InstanceState.Ready || w.ConfirmedDead) continue;

            double effSpeed = Math.Max(0.1, w.LastKnownSpeed * w.ObservedSpeedFactor);
            if (effSpeed < minSpeed) continue;

            double elapsed = Math.Max(0.0, (now - jt.AssignedAt).TotalSeconds);
            double remSec = Math.Max(0.1, jt.EstimatedWorkSecondsOrZero(jt) / effSpeed - elapsed);
            if (remSec < soonest) soonest = remSec;
        }
        return soonest;
    }

    private bool HasOtherHealthyApi(long? excludeId)
    {
        foreach (var ep in _endpoints.Values)
        {
            if (ep.Role == InstanceRole.Api &&
                ep.Id != excludeId &&
                ep.State == InstanceState.Ready &&
                ep.LastKnownMode == EndpointMode.AllowTraffic &&
                !ep.ConfirmedDead)
            {
                return true;
            }
        }
        return false;
    }

    private bool HasOtherFasterHealthyWorker(long? excludeId, double minSpeed)
    {
        foreach (var ep in _endpoints.Values)
        {
            if (ep.Role == InstanceRole.Worker &&
                ep.Id != excludeId &&
                ep.State == InstanceState.Ready &&
                ep.LastKnownMode == EndpointMode.AllowTraffic &&
                !ep.ConfirmedDead &&
                ep.LastKnownSpeed * ep.ObservedSpeedFactor >= minSpeed)
            {
                return true;
            }
        }
        return false;
    }

    private KeyStats GetOrCreateKeyStats(string key, TimeSpan now)
    {
        if (!_keyStats.TryGetValue(key, out var stats))
        {
            stats = new KeyStats(now);
            _keyStats[key] = stats;
        }
        return stats;
    }

    private EndpointTracker GetOrCreateEndpoint(long id, InstanceRole? role, TimeSpan now)
    {
        if (!_endpoints.TryGetValue(id, out var tracker))
        {
            tracker = new EndpointTracker(id, role, now);
            _endpoints[id] = tracker;
        }
        else if (role.HasValue)
        {
            tracker.Role = role.Value;
        }
        return tracker;
    }

    private double ComputeEntryUtility(CacheEntryInfo entry, TimeSpan now, out double density)
    {
        if (entry.ExpiresAt <= now)
        {
            density = 0.0;
            return 0.0;
        }

        var stats = GetOrCreateKeyStats(entry.Key, now);
        double maxUsefulAge = stats.GetMaxUsefulAgeSeconds();
        double remByFreshness = maxUsefulAge - (now - entry.SourceObservedAt).TotalSeconds;
        double remByTtl = (entry.ExpiresAt - now).TotalSeconds;
        double remainingSec = Math.Min(remByFreshness, remByTtl);

        if (remainingSec <= 0.05)
        {
            density = 0.0;
            return 0.0;
        }

        double rate = stats.GetEffectiveRate(now);
        double expectedHits = rate * remainingSec;
        double hitValue = ComputeHitValue(stats);
        double utility = expectedHits * hitValue;

        density = utility / Math.Max(1.0, entry.SizeBytes);
        return utility;
    }

    private double ComputeNewValueUtility(KeyStats stats, TimeSpan now, double remainingUsefulSec)
    {
        double rate = Math.Max(stats.GetEffectiveRate(now), 0.08);
        double expectedHits = rate * remainingUsefulSec;
        return expectedHits * ComputeHitValue(stats);
    }

    private double ComputeHitValue(KeyStats stats)
    {
        double apiCostPerSlotSec = _settings != null
            ? (double)_settings.Api.PricePerSecond / Math.Max(1, _settings.Api.Slots)
            : 0.03;

        double savedApiCost = stats.LastKind == RequestKind.Preview ? _ewmaApiLatencySec * apiCostPerSlotSec * 3.0 : 0.0;
        double savedDbBonus = stats.EwmaFetchSec * 1.2;
        return stats.EwmaRevenue + savedApiCost + savedDbBonus;
    }

    // Универсальная кривая выживаемости клиента Generate на общем диапазоне [15, 60] сек
    private static double EstimateGenerateSurvival(double finishAgeSec)
    {
        if (finishAgeSec <= 15.0) return 1.0;
        if (finishAgeSec >= 60.0) return 0.0;
        double x = (finishAgeSec - 15.0) / 45.0;
        return Math.Pow(1.0 - x, 1.8);
    }

    // --- Вспомогательные структуры данных ---

    private struct DecayingRate
    {
        private readonly double _tauSec;
        private double _value;
        private TimeSpan _updatedAt;

        public DecayingRate(double tauSec)
        {
            _tauSec = Math.Max(0.5, tauSec);
            _value = 0.0;
            _updatedAt = TimeSpan.Zero;
        }

        public void Add(double amount, TimeSpan now)
        {
            Decay(now);
            _value += amount / _tauSec;
        }

        public double GetValue(TimeSpan now)
        {
            Decay(now);
            return _value;
        }

        private void Decay(TimeSpan now)
        {
            double dt = (now - _updatedAt).TotalSeconds;
            if (dt > 0.0)
            {
                _value *= Math.Exp(-dt / _tauSec);
                _updatedAt = now;
            }
        }
    }

    private sealed class KeyStats
    {
        private DecayingRate _fastRate = new(5.0);
        private DecayingRate _slowRate = new(22.0);
        private double _ewmaMaxAgeSec = 2.0;
        private double _peakMaxAgeSec = 2.0;
        private TimeSpan _peakUpdatedAt;

        public RequestKind LastKind { get; private set; } = RequestKind.Metadata;
        public double EwmaRevenue { get; private set; } = 0.05;
        public double EwmaFetchSec { get; set; } = 0.03;

        public KeyStats(TimeSpan now)
        {
            _peakUpdatedAt = now;
        }

        public void RecordAccess(RequestInfo req, TimeSpan now)
        {
            _fastRate.Add(1.0, now);
            _slowRate.Add(1.0, now);

            LastKind = req.Kind;
            EwmaRevenue = 0.75 * EwmaRevenue + 0.25 * (double)req.Revenue;

            double ageSec = Math.Max(0.1, req.MaxDataAge.TotalSeconds);
            _ewmaMaxAgeSec = 0.75 * _ewmaMaxAgeSec + 0.25 * ageSec;

            double dt = Math.Max(0.0, (now - _peakUpdatedAt).TotalSeconds);
            _peakMaxAgeSec = Math.Max(_peakMaxAgeSec * Math.Exp(-dt / 45.0), ageSec);
            _peakUpdatedAt = now;
        }

        public double GetEffectiveRate(TimeSpan now) =>
            Math.Max(_fastRate.GetValue(now), _slowRate.GetValue(now));

        public double GetMaxUsefulAgeSeconds() =>
            Math.Max(_ewmaMaxAgeSec, _peakMaxAgeSec);
    }

    private sealed class EndpointTracker
    {
        public long Id { get; }
        public InstanceRole? Role { get; set; }
        public InstanceState State { get; set; } = InstanceState.Ready;
        public EndpointMode LastKnownMode { get; private set; } = EndpointMode.AllowTraffic;
        public double LastKnownSpeed { get; private set; } = 1.0;

        public TimeSpan? ReadyAt { get; set; }
        public TimeSpan? IdleSince { get; set; }
        public TimeSpan? LastHeartbeatAt { get; set; }
        public TimeSpan? LastProcessedProbeTime { get; set; }
        public TimeSpan? LastProbeAttemptAt { get; set; }
        public TimeSpan? LastHealthyProbeAt { get; set; }
        public TimeSpan? BlockedSince { get; set; }
        public TimeSpan? BlockedModeSince { get; set; }
        public TimeSpan? RecoveredAt { get; set; }
        public TimeSpan? ConfirmedDeadAt { get; set; }

        public bool ConfirmedDead { get; private set; }
        public int ConsecutiveProbeFailures { get; private set; }
        public double EwmaLatencySec { get; private set; } = 0.05;
        public double RecentErrorRate { get; private set; }
        public double ObservedSpeedFactor { get; set; } = 1.0;

        private double _hiddenWork;
        private TimeSpan _hiddenWorkUpdatedAt;

        public EndpointTracker(long id, InstanceRole? role, TimeSpan now)
        {
            Id = id;
            Role = role;
            ReadyAt = now;
            IdleSince = now;
            _hiddenWorkUpdatedAt = now;
        }

        public void UpdateFromEndpointInfo(EndpointInfo info, TimeSpan now)
        {
            Role = info.Role;
            State = info.State;
            LastKnownMode = info.Mode;
            if (info.Speed > 0.0) LastKnownSpeed = info.Speed;

            bool isBusy = info.Role == InstanceRole.Api ? info.OutstandingCalls > 0 : info.AssignedJobs > 0;
            if (info.State == InstanceState.Ready && !isBusy)
                IdleSince ??= now;
            else
                IdleSince = null;

            if (info.Mode == EndpointMode.AllowTraffic)
                BlockedModeSince = null;
            else
                BlockedModeSince ??= now;

            if (info.LastHeartbeat.HasValue &&
                (!LastHeartbeatAt.HasValue || info.LastHeartbeat.Value > LastHeartbeatAt.Value))
            {
                LastHeartbeatAt = info.LastHeartbeat.Value;
            }
        }

        public void RecordCallOutcome(RequestOutcome outcome, TimeSpan? elapsed, TimeSpan now)
        {
            if (outcome == RequestOutcome.Success)
            {
                if (elapsed.HasValue)
                    EwmaLatencySec = 0.85 * EwmaLatencySec + 0.15 * elapsed.Value.TotalSeconds;
                RecentErrorRate *= 0.82;
            }
            else if (outcome == RequestOutcome.Timeout)
            {
                RecentErrorRate = 0.72 * RecentErrorRate + 0.28;
                DecayHiddenWork(now, Math.Max(0.15, EwmaLatencySec * 2.0));
                _hiddenWork = Math.Min(12.0, _hiddenWork + 1.0);
            }
            else if (outcome == RequestOutcome.Unavailable)
            {
                RecentErrorRate = 0.65 * RecentErrorRate + 0.35;
            }
            else if (outcome == RequestOutcome.Rejected)
            {
                RecentErrorRate = 0.88 * RecentErrorRate + 0.12;
            }
        }

        public double GetDecayedHiddenWork(TimeSpan now, double fallbackLatencySec)
        {
            DecayHiddenWork(now, Math.Max(0.15, Math.Max(EwmaLatencySec, fallbackLatencySec) * 2.0));
            return _hiddenWork;
        }

        private void DecayHiddenWork(TimeSpan now, double tauSec)
        {
            double dt = (now - _hiddenWorkUpdatedAt).TotalSeconds;
            if (dt > 0.0)
            {
                _hiddenWork *= Math.Exp(-dt / tauSec);
                _hiddenWorkUpdatedAt = now;
            }
        }

        public void MarkDead(TimeSpan now)
        {
            if (ConfirmedDead && ConfirmedDeadAt.HasValue && now <= ConfirmedDeadAt.Value)
                return;
            if (!ConfirmedDead) BlockedSince = now;
            ConfirmedDead = true;
            ConfirmedDeadAt = now;
            LastProbeAttemptAt = now;
            ConsecutiveProbeFailures++;
        }

        public void MarkHealthyByProbe(TimeSpan now)
        {
            ConfirmedDead = false;
            BlockedSince = null;
            RecoveredAt = now;
            LastHealthyProbeAt = now;
            ConsecutiveProbeFailures = 0;
            RecentErrorRate *= 0.25;
        }

        public void MarkHealthyByHeartbeat(TimeSpan now)
        {
            ConfirmedDead = false;
            BlockedSince = null;
            RecoveredAt = now;
            ConsecutiveProbeFailures = 0;
            RecentErrorRate *= 0.35;
        }
    }

    private sealed class JobTracker
    {
        public long WorkerId { get; }
        public TimeSpan AssignedAt { get; }
        public double EstimatedWorkSec { get; }

        public JobTracker(long workerId, TimeSpan assignedAt, double estimatedWorkSec)
        {
            WorkerId = workerId;
            AssignedAt = assignedAt;
            EstimatedWorkSec = estimatedWorkSec;
        }

        public double EstimatedWorkSecondsOrZero(JobTracker jt) => jt.EstimatedWorkSec;
    }

    // --- Адаптированная RPC-стратегия из 1-й лабораторной ---

    private sealed class AdaptiveRequestPolicy : IRequestPolicy
    {
        private sealed class KindStats
        {
            public readonly Queue<double> RecentSuccessSec = new();
            public double SrttSec;
            public double RttVarSec;
            public bool HasRtt;
            public double TimeoutMultiplier = 1.45;
            public int ConsecutiveTimeouts;

            public readonly double MinTimeoutSec;
            public readonly double MaxTimeoutSec;
            public readonly double DefaultTimeoutSec;
            public readonly int MaxAttempts;

            public KindStats(double minSec, double maxSec, double defSec, int maxAttempts)
            {
                MinTimeoutSec = minSec;
                MaxTimeoutSec = maxSec;
                DefaultTimeoutSec = defSec;
                MaxAttempts = maxAttempts;
            }

            public void RecordSuccess(double elapsedSec)
            {
                RecentSuccessSec.Enqueue(elapsedSec);
                if (RecentSuccessSec.Count > 24)
                    RecentSuccessSec.Dequeue();

                if (!HasRtt)
                {
                    SrttSec = elapsedSec;
                    RttVarSec = elapsedSec * 0.5;
                    HasRtt = true;
                }
                else
                {
                    double err = Math.Abs(elapsedSec - SrttSec);
                    RttVarSec = 0.75 * RttVarSec + 0.25 * err;
                    SrttSec = 0.875 * SrttSec + 0.125 * elapsedSec;
                }

                ConsecutiveTimeouts = 0;
                if (RecentSuccessSec.Count >= 8)
                    TimeoutMultiplier = Math.Max(1.35, TimeoutMultiplier - 0.015);
            }

            public double ComputeTimeoutSec(int attempt)
            {
                double baseSec;
                if (RecentSuccessSec.Count == 0)
                {
                    baseSec = DefaultTimeoutSec;
                }
                else
                {
                    var sorted = RecentSuccessSec.ToArray();
                    Array.Sort(sorted);
                    int idx = Math.Min(sorted.Length - 1, (int)(sorted.Length * 0.95));
                    double p95 = sorted[idx];
                    double rto = HasRtt ? SrttSec + 4.0 * RttVarSec : p95 * 1.4;
                    baseSec = Math.Max(p95 * TimeoutMultiplier, rto);
                }

                if (ConsecutiveTimeouts > 0)
                    baseSec *= Math.Pow(1.45, Math.Min(6, ConsecutiveTimeouts));

                if (attempt > 1)
                    baseSec *= 1.0 + 0.25 * Math.Min(3, attempt - 1);

                return Math.Clamp(baseSec, MinTimeoutSec, MaxTimeoutSec);
            }
        }

        private readonly Sonich_SystemPolicy _owner;
        private readonly KindStats _metadataStats = new(0.08, 0.75, 0.16, 3);
        private readonly KindStats _previewStats = new(0.13, 1.45, 0.28, 4);
        private readonly KindStats _generateStats = new(0.09, 1.50, 0.22, 8);
        private readonly KindStats _fallbackStats = new(0.09, 1.25, 0.22, 3);

        public AdaptiveRequestPolicy(Sonich_SystemPolicy owner)
        {
            _owner = owner;
        }

        private KindStats GetStats(RequestInfo? req) => req?.Kind switch
        {
            RequestKind.Metadata => _metadataStats,
            RequestKind.Preview => _previewStats,
            RequestKind.Generate => _generateStats,
            _ => _fallbackStats
        };

        public TimeSpan GetTimeout(RequestContext context, Random random)
        {
            _owner.TryGetRequest(context.RequestId, out var req);
            var stats = GetStats(req);
            double timeoutSec = stats.ComputeTimeoutSec(context.Attempt);

            if (req != null)
            {
                double elapsedSec = (_owner._now - req.CreatedAt).TotalSeconds;
                double softLimitSec = req.Kind switch
                {
                    RequestKind.Metadata => 1.45,
                    RequestKind.Preview => 2.90,
                    RequestKind.Generate => 50.0,
                    _ => 3.0
                };

                double remaining = softLimitSec - elapsedSec;
                if (remaining > stats.MinTimeoutSec && timeoutSec > remaining)
                    timeoutSec = remaining;
            }

            return TimeSpan.FromSeconds(Math.Clamp(timeoutSec, stats.MinTimeoutSec, stats.MaxTimeoutSec));
        }

        public RetryDecision OnResult(RequestObservation observation, Random random)
        {
            _owner.TryGetRequest(observation.RequestId, out var req);
            var stats = GetStats(req);

            if (observation.Outcome == RequestOutcome.Success)
            {
                stats.RecordSuccess(Math.Max(0.001, observation.Elapsed.TotalSeconds));
                return RetryDecision.NoRetry();
            }

            if (observation.Outcome == RequestOutcome.PolicyRejected)
                return RetryDecision.NoRetry();

            if (observation.Attempt >= stats.MaxAttempts)
                return RetryDecision.NoRetry();

            if (req != null)
            {
                double totalAgeSec = (_owner._now - req.CreatedAt).TotalSeconds;
                double stopRetryAgeSec = req.Kind switch
                {
                    RequestKind.Metadata => 1.20,
                    RequestKind.Preview => 2.50,
                    RequestKind.Generate => 48.0,
                    _ => 2.50
                };
                if (totalAgeSec >= stopRetryAgeSec)
                    return RetryDecision.NoRetry();
            }

            double baseDelayMs;
            switch (observation.Outcome)
            {
                case RequestOutcome.Unavailable:
                    _owner._lastEndpointByRequest.TryGetValue(observation.RequestId, out var lastEp);
                    bool hasBackup = _owner.HasOtherHealthyApi(lastEp);
                    if (hasBackup)
                        baseDelayMs = 15.0;
                    else
                        baseDelayMs = (req?.Kind == RequestKind.Generate ? 130.0 : 120.0) * Math.Pow(1.7, observation.Attempt - 1);
                    break;

                case RequestOutcome.Rejected:
                    baseDelayMs = 55.0 * Math.Pow(1.8, observation.Attempt - 1);
                    break;

                case RequestOutcome.Stale:
                    if (observation.Attempt >= 2)
                        return RetryDecision.NoRetry();
                    baseDelayMs = 10.0;
                    break;

                case RequestOutcome.Timeout:
                default:
                    stats.ConsecutiveTimeouts++;
                    stats.TimeoutMultiplier = Math.Min(2.4, stats.TimeoutMultiplier + 0.12);
                    baseDelayMs = (req?.Kind == RequestKind.Generate ? 35.0 : 45.0) * Math.Pow(1.8, observation.Attempt - 1);
                    break;
            }

            double jitterMs = random.NextDouble() * 0.25 * baseDelayMs;
            double maxDelayMs = req?.Kind == RequestKind.Generate ? 1500.0 : 500.0;
            double delayMs = Math.Min(baseDelayMs + jitterMs, maxDelayMs);

            return RetryDecision.RetryAfter(TimeSpan.FromMilliseconds(delayMs));
        }
    }
}

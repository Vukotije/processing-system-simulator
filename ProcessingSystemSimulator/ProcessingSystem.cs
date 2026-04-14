using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace ProcessingSystemSimulator
{
    public class ProcessingSystem : IDisposable
    {
        public static readonly TimeSpan DefaultJobTimeout = TimeSpan.FromSeconds(2);
        public const int MaxAttempts = 3;

        private readonly SystemConfig _config;
        private readonly TimeSpan _jobTimeout;

        private readonly PriorityQueue<Job, (int Priority, long Sequence)> _queue =
            new PriorityQueue<Job, (int, long)>();
        private readonly object _queueLock = new object();
        private readonly SemaphoreSlim _signal = new SemaphoreSlim(0);

        private readonly ConcurrentDictionary<Guid, JobHandle> _handles = new ConcurrentDictionary<Guid, JobHandle>();
        private readonly ConcurrentDictionary<Guid, TaskCompletionSource<int>> _completions =
            new ConcurrentDictionary<Guid, TaskCompletionSource<int>>();

        private readonly CancellationTokenSource _cts = new CancellationTokenSource();
        private readonly List<Task> _workers = new List<Task>();

        private readonly object _statsLock = new object();
        private readonly List<CompletedRecord> _records = new List<CompletedRecord>();

        private long _sequence;

        public event EventHandler<JobCompletedEventArgs> JobCompleted;
        public event EventHandler<JobFailedEventArgs> JobFailed;

        public ProcessingSystem(SystemConfig config) : this(config, DefaultJobTimeout) { }

        public ProcessingSystem(SystemConfig config, TimeSpan jobTimeout)
        {
            _config = config ?? throw new ArgumentNullException(nameof(config));
            _jobTimeout = jobTimeout;

            for (int i = 0; i < config.WorkerCount; i++)
            {
                _workers.Add(Task.Factory.StartNew(
                    WorkerLoop,
                    _cts.Token,
                    TaskCreationOptions.LongRunning,
                    TaskScheduler.Default).Unwrap());
            }

            if (config.Jobs != null)
            {
                foreach (var job in config.Jobs)
                {
                    try { Submit(job); }
                    catch (InvalidOperationException) { break; }
                }
            }
        }

        public JobHandle Submit(Job job)
        {
            if (job == null) throw new ArgumentNullException(nameof(job));

            if (_handles.TryGetValue(job.Id, out var existing))
            {
                return existing;
            }

            var tcs = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
            var handle = new JobHandle { Id = job.Id, Result = tcs.Task };

            if (!_handles.TryAdd(job.Id, handle))
            {
                return _handles[job.Id];
            }
            _completions[job.Id] = tcs;

            lock (_queueLock)
            {
                if (_queue.Count >= _config.MaxQueueSize)
                {
                    _handles.TryRemove(job.Id, out _);
                    _completions.TryRemove(job.Id, out _);
                    throw new InvalidOperationException("Queue is full");
                }

                _queue.Enqueue(job, (job.Priority, Interlocked.Increment(ref _sequence)));
            }

            _signal.Release();
            return handle;
        }

        public IEnumerable<Job> GetTopJobs(int n)
        {
            if (n <= 0) return new List<Job>();

            lock (_queueLock)
            {
                return _queue.UnorderedItems
                    .OrderBy(item => item.Priority.Priority)
                    .ThenBy(item => item.Priority.Sequence)
                    .Take(n)
                    .Select(item => item.Element)
                    .ToList();
            }
        }

        public Job GetJob(Guid id)
        {
            lock (_queueLock)
            {
                return _queue.UnorderedItems
                    .Select(item => item.Element)
                    .FirstOrDefault(j => j.Id == id);
            }
        }

        public IReadOnlyList<CompletedRecord> SnapshotStats()
        {
            lock (_statsLock)
            {
                return _records.ToList();
            }
        }

        public void Stop()
        {
            if (!_cts.IsCancellationRequested)
            {
                _cts.Cancel();
            }

            try { Task.WaitAll(_workers.ToArray(), TimeSpan.FromSeconds(5)); }
            catch { }
        }

        public void Dispose()
        {
            Stop();
            _signal.Dispose();
            _cts.Dispose();
        }

        private async Task WorkerLoop()
        {
            while (!_cts.IsCancellationRequested)
            {
                try
                {
                    await _signal.WaitAsync(_cts.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    return;
                }

                Job job = null;
                lock (_queueLock)
                {
                    if (_queue.Count > 0)
                    {
                        _queue.TryDequeue(out job, out _);
                    }
                }

                if (job == null) continue;

                try
                {
                    await ProcessJob(job).ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    Console.Error.WriteLine($"Worker loop error for {job.Id}: {ex.Message}");
                }
            }
        }

        private async Task ProcessJob(Job job)
        {
            if (!_completions.TryGetValue(job.Id, out var tcs)) return;

            Exception lastError = null;

            for (int attempt = 1; attempt <= MaxAttempts; attempt++)
            {
                if (_cts.IsCancellationRequested) return;

                var sw = Stopwatch.StartNew();
                using var attemptCts = CancellationTokenSource.CreateLinkedTokenSource(_cts.Token);

                var work = Task.Run(() =>
                {
                    return job.Type switch
                    {
                        JobType.Prime => PrimeExecutor.Execute(job.Payload, attemptCts.Token),
                        JobType.IO => IOExecutor.Execute(job.Payload, attemptCts.Token),
                        _ => throw new InvalidOperationException($"Unknown job type: {job.Type}")
                    };
                }, attemptCts.Token);

                var timeoutTask = Task.Delay(_jobTimeout, attemptCts.Token);
                var finished = await Task.WhenAny(work, timeoutTask).ConfigureAwait(false);

                if (finished == work && work.IsCompletedSuccessfully)
                {
                    sw.Stop();
                    attemptCts.Cancel();

                    int result = work.Result;
                    RecordStats(job.Type, sw.Elapsed.TotalMilliseconds, failed: false);
                    RaiseCompleted(new JobCompletedEventArgs
                    {
                        JobId = job.Id,
                        Type = job.Type,
                        Result = result,
                        Duration = sw.Elapsed
                    });

                    tcs.TrySetResult(result);
                    _completions.TryRemove(job.Id, out _);
                    return;
                }

                sw.Stop();
                attemptCts.Cancel();

                if (finished == work)
                {
                    lastError = work.Exception?.GetBaseException() ?? new Exception("Unknown execution failure");
                }
                else
                {
                    lastError = new TimeoutException($"Job exceeded {_jobTimeout.TotalSeconds:0.#}s timeout");
                }

                bool aborted = attempt == MaxAttempts;

                RaiseFailed(new JobFailedEventArgs
                {
                    JobId = job.Id,
                    Type = job.Type,
                    Reason = lastError.Message,
                    Attempt = attempt,
                    Aborted = aborted
                });

                if (aborted)
                {
                    RecordStats(job.Type, sw.Elapsed.TotalMilliseconds, failed: true);
                    tcs.TrySetException(new JobAbortedException(
                        $"Job {job.Id} aborted after {MaxAttempts} attempts: {lastError.Message}",
                        lastError));
                    _completions.TryRemove(job.Id, out _);
                    return;
                }
            }
        }

        private void RaiseCompleted(JobCompletedEventArgs args)
        {
            var handler = JobCompleted;
            try { handler?.Invoke(this, args); }
            catch (Exception ex) { Console.Error.WriteLine($"JobCompleted handler threw: {ex.Message}"); }
        }

        private void RaiseFailed(JobFailedEventArgs args)
        {
            var handler = JobFailed;
            try { handler?.Invoke(this, args); }
            catch (Exception ex) { Console.Error.WriteLine($"JobFailed handler threw: {ex.Message}"); }
        }

        private void RecordStats(JobType type, double durationMs, bool failed)
        {
            lock (_statsLock)
            {
                _records.Add(new CompletedRecord
                {
                    Type = type,
                    DurationMs = durationMs,
                    Failed = failed
                });
            }
        }
    }

    public class CompletedRecord
    {
        public JobType Type { get; set; }
        public double DurationMs { get; set; }
        public bool Failed { get; set; }
    }
}

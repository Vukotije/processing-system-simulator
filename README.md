# Industrial Processing System Simulator

A small C# / .NET 8 simulator of an industrial job-processing system. It models how a control-and-monitoring backend would accept heterogeneous jobs, schedule them by priority across a pool of worker threads, enforce per-job timeouts with retries, and emit observability data (an asynchronous event log plus rolling XML reports) — all under concurrent load.

University task for the course of *Software for Control and Monitoring Systems*.

## What it does

- **Loads configuration from XML** (`config/system-config.xml`) — worker count, queue capacity, and an initial batch of jobs.
- **Accepts two kinds of jobs**:
  - `Prime` — CPU-bound: counts primes up to `N` using multiple threads (`Parallel.For` with a clamped degree of parallelism).
  - `IO` — simulated I/O: sleeps for a configured delay, then returns a random integer.
- **Schedules jobs with a thread-safe priority queue.** Lower priority number = higher priority; equal priorities are served FIFO.
- **Runs a pool of async worker tasks** that each pull the next highest-priority job, execute it, and raise a completion or failure event.
- **Enforces a 2-second timeout per attempt**, with up to 2 automatic retries (3 attempts total). If the third attempt times out, the job is aborted and logged as `ABORT`.
- **Guarantees idempotency by `Job.Id`** — submitting the same job twice returns the original handle and never re-queues it.
- **Logs every state change asynchronously** to `logs/system.log` via a background drain thread, so the hot path is never blocked by disk I/O.
- **Writes periodic XML reports** to `reports/` aggregating per-type counts, failures, and average durations. Only the most recent 10 reports are kept on disk; older ones are pruned automatically.
- **Shuts down gracefully** on Enter — producers stop, workers drain, timer disposes, log flushes.

The test project verifies the whole acceptance checklist in a time-independent way (no `Thread.Sleep` used to wait on results — only `TaskCompletionSource` + `Task.WaitAsync`), so the suite runs in ~1 second.

## Requirements

- .NET 8 SDK (the project targets `net8.0`).
- Windows / Linux / macOS — no platform-specific APIs used.

## Layout

```
processing-system-simulator/
├── ProcessingSystemSimulator.sln
├── config/
│   └── system-config.xml        # default config loaded at startup
├── ProcessingSystemSimulator/   # main console app
└── ProcessingSystemSimulator.Tests/  # xUnit test project
```

## Build & Run

From the solution folder:

```bash
dotnet build
dotnet run --project ProcessingSystemSimulator
```

The app loads `config/system-config.xml` (relative to the working directory), starts workers, seeds the initial jobs, and spins up 2 producer tasks that randomly submit new jobs. Press **ENTER** to stop.

Runtime artifacts:
- `logs/system.log` — one line per event (`[DateTime][Status] JobId, Result`).
- `reports/report_*.xml` — one report per minute, oldest pruned when more than 10 exist.

To load a different config file, pass its path as the first argument:

```bash
dotnet run --project ProcessingSystemSimulator -- path/to/my-config.xml
```

## Tests

```bash
dotnet test
```

17 tests cover the acceptance checklist: submit/completion, priority ordering, idempotency, queue-full rejection, `GetTopJobs` / `GetJob`, 2-second timeout with 3 attempts and `ABORT`, `JobCompleted` / `JobFailed` events, config parsing, logger output, report XML shape, and 10-report retention. No test waits with `Thread.Sleep`.

## Public API

```csharp
public class ProcessingSystem
{
    public ProcessingSystem(SystemConfig config);

    public event EventHandler<JobCompletedEventArgs> JobCompleted;
    public event EventHandler<JobFailedEventArgs>    JobFailed;

    public JobHandle          Submit(Job job);
    public IEnumerable<Job>   GetTopJobs(int n);
    public Job                GetJob(Guid id);
}

public class Job
{
    public Guid    Id       { get; set; }
    public JobType Type     { get; set; }   // Prime | IO
    public string  Payload  { get; set; }
    public int     Priority { get; set; }   // lower number = higher priority
}

public class JobHandle
{
    public Guid       Id     { get; set; }
    public Task<int>  Result { get; set; }
}
```

## Configuration Format

```xml
<?xml version="1.0" encoding="utf-8"?>
<SystemConfig>
    <WorkerCount>5</WorkerCount>
    <MaxQueueSize>100</MaxQueueSize>
    <Jobs>
        <Job Type="Prime" Payload="numbers:10_000,threads:3" Priority="1"/>
        <Job Type="IO"    Payload="delay:1_000"              Priority="3"/>
    </Jobs>
</SystemConfig>
```

- `Prime` payload: `numbers:X,threads:Y` — counts primes up to `X` in parallel; `Y` is clamped to `[1, 8]`.
- `IO` payload: `delay:X` — sleeps `X` ms, returns a random integer in `[0, 100]`.
- Underscores in numbers (`10_000`) are stripped before parsing.

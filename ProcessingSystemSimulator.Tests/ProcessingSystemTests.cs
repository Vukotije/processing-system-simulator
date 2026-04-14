using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using ProcessingSystemSimulator;
using Xunit;

namespace ProcessingSystemSimulator.Tests
{
    public class ProcessingSystemTests
    {
        private static readonly TimeSpan TestTimeout = TimeSpan.FromSeconds(15);

        private static SystemConfig MakeConfig(int workers = 2, int max = 100)
        {
            return new SystemConfig
            {
                WorkerCount = workers,
                MaxQueueSize = max,
                Jobs = new List<Job>()
            };
        }

        private static Job IoJob(int delayMs = 50, int priority = 5)
        {
            return new Job
            {
                Id = Guid.NewGuid(),
                Type = JobType.IO,
                Payload = $"delay:{delayMs}",
                Priority = priority
            };
        }

        private static Job PrimeJob(int upper, int threads = 2, int priority = 5)
        {
            return new Job
            {
                Id = Guid.NewGuid(),
                Type = JobType.Prime,
                Payload = $"numbers:{upper},threads:{threads}",
                Priority = priority
            };
        }

        [Fact]
        public async Task Submit_ReturnsHandleAndCompletesIoJob()
        {
            using var sys = new ProcessingSystem(MakeConfig(workers: 1));
            var job = IoJob(delayMs: 20);

            var handle = sys.Submit(job);

            Assert.NotNull(handle);
            Assert.Equal(job.Id, handle.Id);

            int result = await handle.Result.WaitAsync(TestTimeout);
            Assert.InRange(result, 0, 100);
        }

        [Fact]
        public async Task PrimeJob_ReturnsCorrectPrimeCount()
        {
            using var sys = new ProcessingSystem(MakeConfig(workers: 1));
            var job = PrimeJob(upper: 100, threads: 2);

            var handle = sys.Submit(job);
            int result = await handle.Result.WaitAsync(TestTimeout);

            Assert.Equal(25, result);
        }

        [Fact]
        public async Task PrimeJob_ClampsThreadsIntoValidRange()
        {
            using var sys = new ProcessingSystem(MakeConfig(workers: 1));

            var lowClamp = new Job
            {
                Id = Guid.NewGuid(),
                Type = JobType.Prime,
                Payload = "numbers:50,threads:-3",
                Priority = 1
            };
            var highClamp = new Job
            {
                Id = Guid.NewGuid(),
                Type = JobType.Prime,
                Payload = "numbers:50,threads:99",
                Priority = 2
            };

            var r1 = await sys.Submit(lowClamp).Result.WaitAsync(TestTimeout);
            var r2 = await sys.Submit(highClamp).Result.WaitAsync(TestTimeout);

            Assert.Equal(15, r1);
            Assert.Equal(15, r2);
        }

        [Fact]
        public async Task SameJobId_DoesNotExecuteTwice()
        {
            using var sys = new ProcessingSystem(MakeConfig(workers: 1));
            var job = IoJob(delayMs: 30);

            var h1 = sys.Submit(job);
            var h2 = sys.Submit(job);

            Assert.Same(h1, h2);

            int r1 = await h1.Result.WaitAsync(TestTimeout);
            int r2 = await h2.Result.WaitAsync(TestTimeout);
            Assert.Equal(r1, r2);
        }

        [Fact]
        public void Submit_WhenQueueFull_Throws()
        {
            using var sys = new ProcessingSystem(MakeConfig(workers: 0, max: 2));

            sys.Submit(IoJob());
            sys.Submit(IoJob());

            Assert.Throws<InvalidOperationException>(() => sys.Submit(IoJob()));
        }

        [Fact]
        public void GetTopJobs_ReturnsQueuedJobsSortedByPriority()
        {
            using var sys = new ProcessingSystem(MakeConfig(workers: 0, max: 10));

            var low = IoJob(priority: 10);
            var high = IoJob(priority: 1);
            var mid = IoJob(priority: 5);

            sys.Submit(low);
            sys.Submit(high);
            sys.Submit(mid);

            var top = sys.GetTopJobs(3).ToList();

            Assert.Equal(3, top.Count);
            Assert.Equal(high.Id, top[0].Id);
            Assert.Equal(mid.Id, top[1].Id);
            Assert.Equal(low.Id, top[2].Id);
        }

        [Fact]
        public void GetTopJobs_ReturnsSubset()
        {
            using var sys = new ProcessingSystem(MakeConfig(workers: 0, max: 10));

            sys.Submit(IoJob(priority: 3));
            sys.Submit(IoJob(priority: 1));
            sys.Submit(IoJob(priority: 2));

            var top = sys.GetTopJobs(2).ToList();

            Assert.Equal(2, top.Count);
            Assert.Equal(1, top[0].Priority);
            Assert.Equal(2, top[1].Priority);
        }

        [Fact]
        public void GetJob_ReturnsQueuedJob()
        {
            using var sys = new ProcessingSystem(MakeConfig(workers: 0, max: 10));
            var job = IoJob();
            sys.Submit(job);

            var fetched = sys.GetJob(job.Id);

            Assert.NotNull(fetched);
            Assert.Equal(job.Id, fetched.Id);
        }

        [Fact]
        public void GetJob_UnknownId_ReturnsNull()
        {
            using var sys = new ProcessingSystem(MakeConfig(workers: 0, max: 10));
            var fetched = sys.GetJob(Guid.NewGuid());
            Assert.Null(fetched);
        }

        [Fact]
        public async Task SlowJob_TimesOutAndRetriesThreeTimesThenAborts()
        {
            using var sys = new ProcessingSystem(
                MakeConfig(workers: 1, max: 10),
                jobTimeout: TimeSpan.FromMilliseconds(200));

            var job = IoJob(delayMs: 1500);
            var failures = new List<JobFailedEventArgs>();
            var aborted = new TaskCompletionSource<JobFailedEventArgs>(TaskCreationOptions.RunContinuationsAsynchronously);

            sys.JobFailed += (s, e) =>
            {
                lock (failures) { failures.Add(e); }
                if (e.Aborted) aborted.TrySetResult(e);
            };

            var handle = sys.Submit(job);

            var abortArgs = await aborted.Task.WaitAsync(TestTimeout);

            await Assert.ThrowsAsync<JobAbortedException>(async () => await handle.Result.WaitAsync(TestTimeout));

            Assert.Equal(3, failures.Count);
            Assert.Equal(3, abortArgs.Attempt);
            Assert.True(abortArgs.Aborted);
        }

        [Fact]
        public async Task JobCompleted_Event_Fires_OnSuccess()
        {
            using var sys = new ProcessingSystem(MakeConfig(workers: 1));

            var tcs = new TaskCompletionSource<JobCompletedEventArgs>(TaskCreationOptions.RunContinuationsAsynchronously);
            sys.JobCompleted += (s, e) => tcs.TrySetResult(e);

            var job = IoJob(delayMs: 10);
            var handle = sys.Submit(job);

            var args = await tcs.Task.WaitAsync(TestTimeout);
            await handle.Result.WaitAsync(TestTimeout);

            Assert.Equal(job.Id, args.JobId);
            Assert.Equal(JobType.IO, args.Type);
            Assert.InRange(args.Result, 0, 100);
        }

        [Fact]
        public async Task MultipleJobs_AllComplete_Concurrently()
        {
            using var sys = new ProcessingSystem(MakeConfig(workers: 4));

            var handles = Enumerable.Range(0, 10)
                .Select(_ => sys.Submit(IoJob(delayMs: 20)))
                .ToList();

            var results = await Task.WhenAll(handles.Select(h => h.Result)).WaitAsync(TestTimeout);

            Assert.Equal(10, results.Length);
            Assert.All(results, r => Assert.InRange(r, 0, 100));
        }

        [Fact]
        public void SystemConfig_Load_ParsesProvidedXml()
        {
            var xmlPath = Path.Combine(AppContext.BaseDirectory, "config", "system-config.xml");
            Assert.True(File.Exists(xmlPath), $"Config file missing at {xmlPath}");

            var config = SystemConfig.Load(xmlPath);

            Assert.Equal(5, config.WorkerCount);
            Assert.Equal(100, config.MaxQueueSize);
            Assert.Equal(5, config.Jobs.Count);
            Assert.Contains(config.Jobs, j => j.Type == JobType.Prime);
            Assert.Contains(config.Jobs, j => j.Type == JobType.IO);
        }

        [Fact]
        public async Task Logger_WritesEntriesToFile()
        {
            var tempFile = Path.Combine(Path.GetTempPath(), $"test_log_{Guid.NewGuid():N}.log");
            try
            {
                using (var logger = new Logger(tempFile))
                {
                    logger.Log("OK", Guid.NewGuid(), "42");
                    logger.Log("ABORT", Guid.NewGuid(), "timeout");
                }

                var lines = await File.ReadAllLinesAsync(tempFile);
                Assert.Equal(2, lines.Length);
                Assert.Contains("[OK]", lines[0]);
                Assert.Contains("42", lines[0]);
                Assert.Contains("[ABORT]", lines[1]);
            }
            finally
            {
                if (File.Exists(tempFile)) File.Delete(tempFile);
            }
        }

        [Fact]
        public async Task ReportGenerator_WritesXmlReport_WithGroupedStats()
        {
            var tempDir = Path.Combine(Path.GetTempPath(), $"reports_{Guid.NewGuid():N}");
            try
            {
                using var sys = new ProcessingSystem(MakeConfig(workers: 2));

                var h1 = sys.Submit(IoJob(delayMs: 10));
                var h2 = sys.Submit(IoJob(delayMs: 10));
                var h3 = sys.Submit(PrimeJob(upper: 30));

                await Task.WhenAll(h1.Result, h2.Result, h3.Result).WaitAsync(TestTimeout);

                using var reporter = new ReportGenerator(sys, tempDir, TimeSpan.FromHours(1));
                var path = reporter.GenerateNow();

                Assert.True(File.Exists(path));

                var content = await File.ReadAllTextAsync(path);
                Assert.Contains("<Report", content);
                Assert.Contains("IO", content);
                Assert.Contains("Prime", content);
                Assert.Contains("Executed", content);
                Assert.Contains("AverageDurationMs", content);
            }
            finally
            {
                if (Directory.Exists(tempDir)) Directory.Delete(tempDir, recursive: true);
            }
        }

        [Fact]
        public async Task ReportGenerator_KeepsOnlyTenReports()
        {
            var tempDir = Path.Combine(Path.GetTempPath(), $"reports_{Guid.NewGuid():N}");
            try
            {
                using var sys = new ProcessingSystem(MakeConfig(workers: 1));
                var h = sys.Submit(IoJob(delayMs: 5));
                await h.Result.WaitAsync(TestTimeout);

                using var reporter = new ReportGenerator(sys, tempDir, TimeSpan.FromHours(1));

                for (int i = 0; i < 15; i++)
                {
                    reporter.GenerateNow();
                    await Task.Delay(10);
                }

                var files = Directory.GetFiles(tempDir, "report_*.xml");
                Assert.True(files.Length <= ReportGenerator.MaxReports,
                    $"Expected <= {ReportGenerator.MaxReports} files, got {files.Length}");
            }
            finally
            {
                if (Directory.Exists(tempDir)) Directory.Delete(tempDir, recursive: true);
            }
        }

        [Fact]
        public async Task PriorityOrdering_QueuedJobsDequeueByPriority()
        {
            using var sys = new ProcessingSystem(MakeConfig(workers: 1));

            var warmup = sys.Submit(IoJob(delayMs: 10));
            await warmup.Result.WaitAsync(TestTimeout);

            using var sys2 = new ProcessingSystem(MakeConfig(workers: 0));

            var low = new Job { Id = Guid.NewGuid(), Type = JobType.IO, Payload = "delay:5", Priority = 10 };
            var mid = new Job { Id = Guid.NewGuid(), Type = JobType.IO, Payload = "delay:5", Priority = 5 };
            var high = new Job { Id = Guid.NewGuid(), Type = JobType.IO, Payload = "delay:5", Priority = 1 };

            sys2.Submit(low);
            sys2.Submit(mid);
            sys2.Submit(high);

            var top = sys2.GetTopJobs(3).ToList();

            Assert.Equal(high.Id, top[0].Id);
            Assert.Equal(mid.Id, top[1].Id);
            Assert.Equal(low.Id, top[2].Id);
        }
    }
}

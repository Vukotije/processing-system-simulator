using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace ProcessingSystemSimulator
{
    internal class Program
    {
        static void Main(string[] args)
        {
            string configPath = args.Length > 0 ? args[0] : "config/system-config.xml";

            try
            {
                var config = SystemConfig.Load(configPath);

                Console.WriteLine($"Loaded config: WorkerCount={config.WorkerCount}, MaxQueueSize={config.MaxQueueSize}, InitialJobs={config.Jobs.Count}");

                using var system = new ProcessingSystem(config);
                using var logger = new Logger("logs/system.log");
                using var reports = new ReportGenerator(system, "reports", TimeSpan.FromMinutes(1));

                system.JobCompleted += (s, e) =>
                    logger.Log("OK", e.JobId, e.Result.ToString());

                system.JobFailed += (s, e) =>
                    logger.Log(e.Aborted ? "ABORT" : "FAIL", e.JobId, $"attempt {e.Attempt}: {e.Reason}");

                system.JobCompleted += (s, e) =>
                    Console.WriteLine($"[OK]    {e.Type} {e.JobId} -> {e.Result} ({e.Duration.TotalMilliseconds:0}ms)");

                system.JobFailed += (s, e) =>
                    Console.WriteLine($"[{(e.Aborted ? "ABORT" : "FAIL")}] {e.Type} {e.JobId} attempt={e.Attempt} reason={e.Reason}");

                using var producerCts = new CancellationTokenSource();
                var producers = StartProducers(system, producerCts.Token, producerCount: 2);

                Console.WriteLine("Processing system running. Press ENTER to stop.");
                Console.ReadLine();

                producerCts.Cancel();
                try { Task.WaitAll(producers.ToArray(), TimeSpan.FromSeconds(3)); }
                catch { }

                system.Stop();
                Console.WriteLine("Stopped.");
            }
            catch (Exception ex)
            {
                Console.Error.WriteLine($"Fatal error: {ex.GetType().Name}: {ex.Message}");
                Console.Error.WriteLine(ex.StackTrace);
            }
        }

        private static List<Task> StartProducers(ProcessingSystem system, CancellationToken ct, int producerCount)
        {
            var tasks = new List<Task>();
            for (int i = 0; i < producerCount; i++)
            {
                int producerIndex = i;
                tasks.Add(Task.Run(async () =>
                {
                    var random = new Random(Environment.TickCount + producerIndex);
                    while (!ct.IsCancellationRequested)
                    {
                        try
                        {
                            var job = CreateRandomJob(random);
                            system.Submit(job);
                        }
                        catch (InvalidOperationException)
                        {
                        }
                        catch (Exception ex)
                        {
                            Console.Error.WriteLine($"Producer {producerIndex} error: {ex.Message}");
                        }

                        try
                        {
                            await Task.Delay(random.Next(200, 800), ct).ConfigureAwait(false);
                        }
                        catch (OperationCanceledException)
                        {
                            return;
                        }
                    }
                }, ct));
            }
            return tasks;
        }

        private static Job CreateRandomJob(Random random)
        {
            bool prime = random.Next(2) == 0;
            if (prime)
            {
                int upper = random.Next(1_000, 50_000);
                int threads = random.Next(1, 9);
                return new Job
                {
                    Id = Guid.NewGuid(),
                    Type = JobType.Prime,
                    Payload = $"numbers:{upper},threads:{threads}",
                    Priority = random.Next(1, 11)
                };
            }

            int delay = random.Next(100, 2500);
            return new Job
            {
                Id = Guid.NewGuid(),
                Type = JobType.IO,
                Payload = $"delay:{delay}",
                Priority = random.Next(1, 11)
            };
        }
    }
}

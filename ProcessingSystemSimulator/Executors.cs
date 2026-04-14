using System;
using System.Threading;
using System.Threading.Tasks;

namespace ProcessingSystemSimulator
{
    public static class PrimeExecutor
    {
        public static int Execute(string payload, CancellationToken ct)
        {
            int upperBound = 0;
            int threads = 1;

            var parts = payload.Replace("_", string.Empty).Split(',');
            foreach (var part in parts)
            {
                var kv = part.Split(':');
                if (kv.Length != 2) continue;

                var key = kv[0].Trim();
                var value = kv[1].Trim();

                if (key.Equals("numbers", StringComparison.OrdinalIgnoreCase))
                {
                    upperBound = int.Parse(value);
                }
                else if (key.Equals("threads", StringComparison.OrdinalIgnoreCase))
                {
                    threads = int.Parse(value);
                }
            }

            threads = Math.Clamp(threads, 1, 8);

            int count = 0;
            var options = new ParallelOptions
            {
                MaxDegreeOfParallelism = threads,
                CancellationToken = ct
            };

            Parallel.For(2, upperBound + 1, options, i =>
            {
                if (IsPrime(i))
                {
                    Interlocked.Increment(ref count);
                }
            });

            return count;
        }

        private static bool IsPrime(int n)
        {
            if (n < 2) return false;
            if (n == 2) return true;
            if (n % 2 == 0) return false;

            for (int i = 3; (long)i * i <= n; i += 2)
            {
                if (n % i == 0) return false;
            }
            return true;
        }
    }

    public static class IOExecutor
    {
        public static int Execute(string payload, CancellationToken ct)
        {
            int delayMs = 0;

            var parts = payload.Replace("_", string.Empty).Split(':');
            if (parts.Length == 2 && parts[0].Trim().Equals("delay", StringComparison.OrdinalIgnoreCase))
            {
                delayMs = int.Parse(parts[1].Trim());
            }

            Thread.Sleep(delayMs);
            return Random.Shared.Next(0, 101);
        }
    }
}

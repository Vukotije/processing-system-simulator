using System;
using System.IO;
using System.Linq;
using System.Threading;
using System.Xml.Linq;

namespace ProcessingSystemSimulator
{
    public class ReportGenerator : IDisposable
    {
        public const int MaxReports = 10;

        private readonly ProcessingSystem _system;
        private readonly string _directory;
        private readonly Timer _timer;
        private int _counter;
        private readonly object _writeLock = new object();

        public ReportGenerator(ProcessingSystem system, string directory, TimeSpan interval)
        {
            _system = system ?? throw new ArgumentNullException(nameof(system));
            _directory = directory;

            Directory.CreateDirectory(_directory);

            _timer = new Timer(_ => SafeGenerate(), null, interval, interval);
        }

        public string GenerateNow()
        {
            return GenerateReport();
        }

        private void SafeGenerate()
        {
            try
            {
                GenerateReport();
            }
            catch (Exception ex)
            {
                Console.Error.WriteLine($"Report generation failed: {ex.Message}");
            }
        }

        private string GenerateReport()
        {
            lock (_writeLock)
            {
                var records = _system.SnapshotStats();

                var groups = from r in records
                             group r by r.Type into g
                             orderby g.Key
                             select new
                             {
                                 Type = g.Key,
                                 Executed = g.Count(x => !x.Failed),
                                 Failed = g.Count(x => x.Failed),
                                 AverageMs = g.Where(x => !x.Failed).Select(x => x.DurationMs).DefaultIfEmpty(0).Average()
                             };

                var doc = new XElement("Report",
                    new XAttribute("generatedAt", DateTime.Now.ToString("yyyy-MM-dd HH:mm:ss")),
                    new XAttribute("totalRecords", records.Count),
                    groups.Select(g => new XElement("JobType",
                        new XAttribute("type", g.Type.ToString()),
                        new XElement("Executed", g.Executed),
                        new XElement("Failed", g.Failed),
                        new XElement("AverageDurationMs", Math.Round(g.AverageMs, 2))
                    ))
                );

                PruneOldReports();

                var index = Interlocked.Increment(ref _counter);
                var filename = $"report_{DateTime.Now:yyyyMMdd_HHmmss}_{index:D3}.xml";
                var fullPath = Path.Combine(_directory, filename);

                doc.Save(fullPath);
                return fullPath;
            }
        }

        private void PruneOldReports()
        {
            var files = Directory.GetFiles(_directory, "report_*.xml")
                .Select(f => new FileInfo(f))
                .OrderBy(fi => fi.LastWriteTime)
                .ToList();

            while (files.Count >= MaxReports)
            {
                try
                {
                    files[0].Delete();
                }
                catch (Exception ex)
                {
                    Console.Error.WriteLine($"Failed to delete old report {files[0].Name}: {ex.Message}");
                }
                files.RemoveAt(0);
            }
        }

        public void Dispose()
        {
            _timer?.Dispose();
        }
    }
}

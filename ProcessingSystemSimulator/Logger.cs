using System;
using System.Collections.Concurrent;
using System.IO;
using System.Threading.Tasks;

namespace ProcessingSystemSimulator
{
    public class Logger : IDisposable
    {
        private readonly BlockingCollection<string> _queue = new BlockingCollection<string>();
        private readonly Task _worker;
        private readonly string _path;

        public Logger(string path)
        {
            _path = path;
            var dir = Path.GetDirectoryName(path);
            if (!string.IsNullOrEmpty(dir))
            {
                Directory.CreateDirectory(dir);
            }

            _worker = Task.Run(Drain);
        }

        public void Log(string status, Guid jobId, string result)
        {
            var line = $"[{DateTime.Now:yyyy-MM-dd HH:mm:ss}][{status}] {jobId}, {result}";
            if (!_queue.IsAddingCompleted)
            {
                _queue.Add(line);
            }
        }

        private void Drain()
        {
            foreach (var line in _queue.GetConsumingEnumerable())
            {
                try
                {
                    File.AppendAllText(_path, line + Environment.NewLine);
                }
                catch (Exception ex)
                {
                    Console.Error.WriteLine($"Logger write failed: {ex.Message}");
                }
            }
        }

        public void Dispose()
        {
            _queue.CompleteAdding();
            try
            {
                _worker.Wait(TimeSpan.FromSeconds(2));
            }
            catch
            {
            }
            _queue.Dispose();
        }
    }
}

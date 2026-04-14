using System;

namespace ProcessingSystemSimulator
{
    public class JobCompletedEventArgs : EventArgs
    {
        public Guid JobId { get; set; }
        public JobType Type { get; set; }
        public int Result { get; set; }
        public TimeSpan Duration { get; set; }
    }

    public class JobFailedEventArgs : EventArgs
    {
        public Guid JobId { get; set; }
        public JobType Type { get; set; }
        public string Reason { get; set; }
        public int Attempt { get; set; }
        public bool Aborted { get; set; }
    }
}

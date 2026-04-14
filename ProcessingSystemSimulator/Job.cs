using System;
using System.Threading.Tasks;

namespace ProcessingSystemSimulator
{
    public enum JobType
    {
        Prime,
        IO
    }

    public class Job
    {
        public Guid Id { get; set; }
        public JobType Type { get; set; }
        public string Payload { get; set; }
        public int Priority { get; set; }

        public Job() { }

        public Job(Guid id, JobType type, string payload, int priority)
        {
            Id = id;
            Type = type;
            Payload = payload;
            Priority = priority;
        }
    }

    public class JobHandle
    {
        public Guid Id { get; set; }
        public Task<int> Result { get; set; }
    }

    public class JobAbortedException : Exception
    {
        public JobAbortedException(string message) : base(message) { }
        public JobAbortedException(string message, Exception inner) : base(message, inner) { }
    }
}

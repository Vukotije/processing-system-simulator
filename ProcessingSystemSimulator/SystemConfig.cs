using System;
using System.Collections.Generic;
using System.Linq;
using System.Xml.Linq;

namespace ProcessingSystemSimulator
{
    public class SystemConfig
    {
        public int WorkerCount { get; set; }
        public int MaxQueueSize { get; set; }
        public List<Job> Jobs { get; set; } = new List<Job>();

        public static SystemConfig Load(string path = "config/system-config.xml")
        {
            var root = XElement.Load(path);

            var config = new SystemConfig
            {
                WorkerCount = (int)root.Element("WorkerCount"),
                MaxQueueSize = (int)root.Element("MaxQueueSize")
            };

            var jobsElement = root.Element("Jobs");
            if (jobsElement != null)
            {
                config.Jobs = (from x in jobsElement.Elements("Job")
                               select new Job
                               {
                                   Id = Guid.NewGuid(),
                                   Type = (JobType)Enum.Parse(typeof(JobType), (string)x.Attribute("Type")),
                                   Payload = (string)x.Attribute("Payload"),
                                   Priority = (int)x.Attribute("Priority")
                               }).ToList();
            }

            return config;
        }
    }
}

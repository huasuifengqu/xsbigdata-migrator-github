using System.Diagnostics.Metrics;
using XsBigData.Migrator.Infrastructure;

namespace XsBigData.Migrator.Tests;

public sealed class JobHealthMetricsTests
{
    [Fact]
    public void CollectorReceivesCommittedRowsAttemptsHealthAndQueueWithBoundedLabels()
    {
        var samples = new List<(string Name, double Value, KeyValuePair<string, object?>[] Tags)>();
        using var collector = new MeterListener();
        collector.InstrumentPublished = (instrument, listener) =>
        {
            if (instrument.Meter.Name == MigratorMetrics.MeterName)
            {
                listener.EnableMeasurementEvents(instrument);
            }
        };
        collector.SetMeasurementEventCallback<long>((instrument, value, tags, _) =>
            samples.Add((instrument.Name, value, tags.ToArray())));
        collector.SetMeasurementEventCallback<int>((instrument, value, tags, _) =>
            samples.Add((instrument.Name, value, tags.ToArray())));
        collector.SetMeasurementEventCallback<double>((instrument, value, tags, _) =>
            samples.Add((instrument.Name, value, tags.ToArray())));
        collector.Start();
        try
        {
            MigratorMetrics.RecordCommittedBatch("mirror", 5, 2);
            MigratorMetrics.RecordAttempt("mirror", "canceled", 1.25);
            MigratorMetrics.RecordRelayHeartbeat();
            MigratorMetrics.RecordHealthSnapshot([("mirror", "idle", 0), ("mirror", "overdue", 90),
                ("mirror", "overdue", 10)]);
            collector.RecordObservableInstruments();

            Assert.Contains(samples, s => s.Name.EndsWith(".batch.commits") && s.Value == 1);
            Assert.Contains(samples, s => s.Name.EndsWith(".import.rows") && s.Value == 5);
            Assert.Contains(samples, s => s.Name.EndsWith(".quarantine.rows") && s.Value == 2);
            Assert.Contains(samples, s => s.Name.EndsWith(".job.attempts") && s.Tags.Any(t => Equals(t.Value, "canceled")));
            Assert.Contains(samples, s => s.Name.EndsWith(".job.duration") && s.Value == 1.25);
            Assert.Contains(samples, s => s.Name.EndsWith(".health.jobs") && s.Value == 2 && s.Tags.Any(t => Equals(t.Value, "overdue")));
            Assert.Contains(samples, s => s.Name.EndsWith(".queue.oldest.age") && s.Value == 90);
            Assert.Contains(samples, s => s.Name.EndsWith(".relay.heartbeat") && s.Tags.Length == 0);
            Assert.All(samples.SelectMany(s => s.Tags), tag => Assert.Contains(tag.Key, new[] { "job.kind", "job.status", "health.state" }));
        }
        finally
        {
            MigratorMetrics.RecordHealthSnapshot([]);
        }
    }
}

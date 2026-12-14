using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using AlmostServiceBus.Core.Diagnostics;

namespace AlmostServiceBus.Tests.TestHelpers;

/// <summary>
/// Records the emulator's spans and measurements while alive. Listeners are process-wide and
/// tests run in parallel, so callers filter by their own namespace (every span and entity
/// measurement carries <see cref="AlmostServiceBusDiagnostics.Tags.Namespace"/>).
/// </summary>
public sealed class TelemetryCapture : IDisposable
{
    private readonly ActivityListener _activityListener;
    private readonly MeterListener _meterListener;

    public sealed record Measurement(string Instrument, long Value, IReadOnlyDictionary<string, object?> Tags)
    {
        public object? Tag(string key) => Tags.GetValueOrDefault(key);
    }

    public ConcurrentQueue<Activity> Activities { get; } = new();

    public ConcurrentQueue<Measurement> Measurements { get; } = new();

    /// <param name="extraSources">Other activity sources to record, e.g. a test's own parent span source.</param>
    public TelemetryCapture(params string[] extraSources)
    {
        _activityListener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == AlmostServiceBusDiagnostics.SourceName || extraSources.Contains(source.Name),
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = Activities.Enqueue,
        };
        ActivitySource.AddActivityListener(_activityListener);

        _meterListener = new MeterListener
        {
            InstrumentPublished = (instrument, listener) =>
            {
                if (instrument.Meter.Name == AlmostServiceBusDiagnostics.SourceName)
                    listener.EnableMeasurementEvents(instrument);
            },
        };
        _meterListener.SetMeasurementEventCallback<long>((instrument, value, tags, _) =>
        {
            var copy = new Dictionary<string, object?>();
            foreach (var tag in tags)
                copy[tag.Key] = tag.Value;
            Measurements.Enqueue(new Measurement(instrument.Name, value, copy));
        });
        _meterListener.Start();
    }

    /// <summary>The emulator's finished spans in <paramref name="namespaceName"/>.</summary>
    public IReadOnlyList<Activity> SpansIn(string namespaceName) =>
        Activities.Where(a => a.Source.Name == AlmostServiceBusDiagnostics.SourceName
                              && Equals(a.GetTagItem(AlmostServiceBusDiagnostics.Tags.Namespace), namespaceName))
            .ToList();

    /// <summary>Measurements of <paramref name="instrument"/> in <paramref name="namespaceName"/>.</summary>
    public IReadOnlyList<Measurement> MeasurementsOf(string instrument, string namespaceName) =>
        Measurements.Where(m => m.Instrument == instrument
                                && Equals(m.Tag(AlmostServiceBusDiagnostics.Tags.Namespace), namespaceName))
            .ToList();

    /// <summary>Reads the observable gauges now.</summary>
    public void RecordObservableInstruments() => _meterListener.RecordObservableInstruments();

    /// <summary>Waits until <paramref name="condition"/> holds; spans stop on broker threads.</summary>
    public static async Task WaitUntilAsync(Func<bool> condition, TimeSpan? timeout = null)
    {
        var deadline = DateTime.UtcNow + (timeout ?? TimeSpan.FromSeconds(10));
        while (!condition())
        {
            if (DateTime.UtcNow > deadline)
                throw new TimeoutException("Telemetry condition not met in time.");
            await Task.Delay(20);
        }
    }

    public void Dispose()
    {
        _activityListener.Dispose();
        _meterListener.Dispose();
    }
}

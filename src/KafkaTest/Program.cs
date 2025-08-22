using System;
using System.Collections.Generic;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Confluent.Kafka;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Prometheus;

namespace KafkaTest;

public class MessageWithTimestamp
{
    public long MessageId { get; set; }
    public DateTime ProducedAt { get; set; }
    public DateTime? ConsumedAt { get; set; }
    public double? LatencyMs { get; set; }
    public string Data { get; set; } = string.Empty;
}

public class KafkaSettings
{
    public string Brokers { get; set; } = "localhost:9092";
    public string Topic { get; set; } = "topic";
    public string ConsumerGroup { get; set; } = "group";
    public int RateLimit { get; set; } = 100;
    public string Mode { get; set; } = "producer";
}

public class KafkaWorker : BackgroundService
{
    private readonly ILogger<KafkaWorker> _logger;
    private readonly KafkaSettings _settings;

    // Metrics
    private static readonly Counter MessagesProduced = Metrics.CreateCounter("kafka_messages_produced", "Total messages produced");
    private static readonly Counter MessagesConsumed = Metrics.CreateCounter("kafka_messages_consumed", "Total messages consumed");
    private static readonly Counter ErrorsTotal = Metrics.CreateCounter("kafka_errors_total", "Total errors");
    private static readonly Gauge MessageRate = Metrics.CreateGauge("kafka_message_rate", "Messages per second");
    private static readonly Histogram MessageLatency = Metrics.CreateHistogram("kafka_message_latency", "Message latency in milliseconds",
        new HistogramConfiguration
        {
            Buckets = Histogram.LinearBuckets(start: 0, width: 10, count: 50)
        });

    private long _messageCount = 0;
    private long _errorCount = 0;
    private DateTime _lastReportTime = DateTime.UtcNow;
    private readonly List<double> _latencies = new();

    public KafkaWorker(ILogger<KafkaWorker> logger, KafkaSettings settings)
    {
        _logger = logger;
        _settings = settings;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // Top-level scope for the entire worker
        using (_logger.BeginScope("Worker: {WorkerMode}, Topic: {WorkerTopic}, Group: {WorkerGroup}, Brokers: {WorkerBrokers}",
            _settings.Mode, _settings.Topic, _settings.ConsumerGroup, _settings.Brokers))
        {
            _logger.LogInformation("Starting Kafka worker");

            if (_settings.Mode.ToLower() == "producer")
            {
                await RunProducer(stoppingToken);
            }
            else if (_settings.Mode.ToLower() == "consumer")
            {
                await RunConsumer(stoppingToken);
            }
            else
            {
                _logger.LogError("Invalid mode: {Mode}. Use 'producer' or 'consumer'", _settings.Mode);
            }
        }
    }

    private async Task RunProducer(CancellationToken stoppingToken)
    {
        var clientId = $"producer-{Guid.NewGuid()}";

        // Producer-specific scope
        using (_logger.BeginScope("Producer: RateLimit={ProducerRateLimit}, ClientId={ProducerClientId}",
            _settings.RateLimit, clientId))
        {
            _logger.LogInformation("Starting producer");

            var config = new ProducerConfig
            {
                BootstrapServers = _settings.Brokers,
                ClientId = clientId,
                Acks = Acks.All,
                LingerMs = 5,
                BatchSize = 16384
            };

            using var producer = new ProducerBuilder<Null, string>(config).Build();

            var timer = new Timer(ReportMetrics, null, TimeSpan.Zero, TimeSpan.FromSeconds(10));

            var delay = _settings.RateLimit > 0 ? TimeSpan.FromMilliseconds(1000.0 / _settings.RateLimit) : TimeSpan.Zero;
            var messageId = 0;

            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    var messageData = new MessageWithTimestamp
                    {
                        MessageId = ++messageId,
                        ProducedAt = DateTime.UtcNow,
                        Data = $"Test message {messageId}"
                    };

                    var message = new Message<Null, string>
                    {
                        Value = JsonSerializer.Serialize(messageData)
                    };

                    var deliveryResult = await producer.ProduceAsync(_settings.Topic, message, stoppingToken);

                    Interlocked.Increment(ref _messageCount);
                    MessagesProduced.Inc();

                    if (_settings.RateLimit > 0)
                    {
                        await Task.Delay(delay, stoppingToken);
                    }
                }
                catch (Exception ex)
                {
                    Interlocked.Increment(ref _errorCount);
                    ErrorsTotal.Inc();
                    _logger.LogError(ex, "Error producing message");
                }
            }
        }
    }

    private async Task RunConsumer(CancellationToken stoppingToken)
    {
        var clientId = $"consumer-{Guid.NewGuid()}";

        // Consumer-specific scope
        using (_logger.BeginScope("Consumer: GroupId={ConsumerGroupId}, ClientId={ConsumerClientId}",
            _settings.ConsumerGroup, clientId))
        {
            _logger.LogInformation("Starting consumer");

            var config = new ConsumerConfig
            {
                BootstrapServers = _settings.Brokers,
                GroupId = _settings.ConsumerGroup,
                AutoOffsetReset = AutoOffsetReset.Earliest,
                EnableAutoCommit = true,
                ClientId = clientId,
                EnableAutoOffsetStore = false,
                StatisticsIntervalMs = 5000
            };

            using var consumer = new ConsumerBuilder<Ignore, string>(config).Build();
            consumer.Subscribe(_settings.Topic);

            var timer = new Timer(ReportMetrics, null, TimeSpan.Zero, TimeSpan.FromSeconds(10));

            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    var consumeResult = consumer.Consume(stoppingToken);

                    if (consumeResult.Message != null)
                    {
                        try
                        {
                            var messageData = JsonSerializer.Deserialize<MessageWithTimestamp>(consumeResult.Message.Value);
                            if (messageData != null)
                            {
                                var consumedAt = DateTime.UtcNow;
                                messageData.ConsumedAt = consumedAt;
                                messageData.LatencyMs = (consumedAt - messageData.ProducedAt).TotalMilliseconds;

                                lock (_latencies)
                                {
                                    _latencies.Add(messageData.LatencyMs.Value);
                                    MessageLatency.Observe(messageData.LatencyMs.Value);
                                }

                                Interlocked.Increment(ref _messageCount);
                                MessagesConsumed.Inc();

                                // Store offset to commit it
                                consumer.StoreOffset(consumeResult);
                            }
                        }
                        catch (JsonException ex)
                        {
                            _logger.LogError(ex, "Error deserializing message");
                        }

                        // Simulate some processing time
                        await Task.Delay(TimeSpan.FromMilliseconds(1), stoppingToken);
                    }
                }
                catch (ConsumeException ex)
                {
                    Interlocked.Increment(ref _errorCount);
                    ErrorsTotal.Inc();

                    // Message processing error with structured logging
                    _logger.LogError(ex, "Error consuming message: Topic={ErrorTopic}, Partition={ErrorPartition}, Offset={ErrorOffset}",
                        ex.ConsumerRecord?.Topic, ex.ConsumerRecord?.Partition, ex.ConsumerRecord?.Offset);
                }
                catch (Exception ex)
                {
                    Interlocked.Increment(ref _errorCount);
                    ErrorsTotal.Inc();
                    _logger.LogError(ex, "Unexpected error");
                }
            }
        }
    }

    private void ReportMetrics(object? state)
    {
        var now = DateTime.UtcNow;
        var elapsed = (now - _lastReportTime).TotalSeconds;
        var currentCount = Interlocked.Read(ref _messageCount);
        var currentErrors = Interlocked.Read(ref _errorCount);

        var rate = elapsed > 0 ? currentCount / elapsed : 0;
        MessageRate.Set(rate);

        double avgLatency = 0;
        double maxLatency = 0;

        lock (_latencies)
        {
            if (_latencies.Count > 0)
            {
                _latencies.Sort();
                avgLatency = CalculateAverage(_latencies);
                maxLatency = _latencies[_latencies.Count - 1];
                _latencies.Clear();
            }
        }

        // Structured metrics logging without scope
        _logger.LogInformation(
            "Performance metrics: MessagesTotal={MessagesTotal}, MessagesPerSecond={MessagesPerSecond}, " +
            "ErrorsTotal={ErrorsTotal}, AverageLatencyMs={AverageLatencyMs}, MaxLatencyMs={MaxLatencyMs}, " +
            "PeriodSeconds={PeriodSeconds}",
            currentCount, Math.Round(rate, 2), currentErrors, Math.Round(avgLatency, 2),
            Math.Round(maxLatency, 2), Math.Round(elapsed, 2));

        _lastReportTime = now;
        Interlocked.Exchange(ref _messageCount, 0);
        Interlocked.Exchange(ref _errorCount, 0);
    }

    private double CalculateAverage(List<double> values)
    {
        if (values.Count == 0) return 0;

        double sum = 0;
        foreach (var value in values)
        {
            sum += value;
        }
        return sum / values.Count;
    }

    private double CalculatePercentile(List<double> values, double percentile)
    {
        if (values.Count == 0) return 0;

        var index = (int)Math.Ceiling(percentile * values.Count) - 1;
        index = Math.Max(0, Math.Min(index, values.Count - 1));
        return values[index];
    }
}

public class Program
{
    public static void Main(string[] args)
    {
        var host = Host.CreateDefaultBuilder(args)
            .ConfigureAppConfiguration((context, config) =>
            {
                config.AddJsonFile("appsettings.json", optional: true, reloadOnChange: true)
                      .AddEnvironmentVariables()
                      .AddCommandLine(args);
            })
            .ConfigureServices((context, services) =>
            {
                // Configure Kafka settings
                var kafkaSettings = context.Configuration.GetSection("Kafka").Get<KafkaSettings>();
                services.AddSingleton(kafkaSettings ?? new KafkaSettings());

                services.AddHostedService<KafkaWorker>();
            })
            .ConfigureLogging((context, logging) =>
            {
                logging.ClearProviders();
                logging.AddJsonConsole(options =>
                {
                    options.JsonWriterOptions = new JsonWriterOptions
                    {
                        Indented = true
                    };
                    options.IncludeScopes = true;
                    options.TimestampFormat = "yyyy-MM-ddTHH:mm:ss.fffZ";
                });
            })
            .UseConsoleLifetime()
            .Build();

        host.Run();
    }
}
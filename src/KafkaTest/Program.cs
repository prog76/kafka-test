using System.Text.Json;
using System.Diagnostics;
using Confluent.Kafka;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Prometheus;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Serilog;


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
    // Maps to Kafka producer request acks. Supported values: "all", "leader", "none"/"0".
    public string Acks { get; set; } = "all";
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
            Buckets = Histogram.ExponentialBuckets(start: 1, factor: 2, count: 14)
        });

    private static readonly Histogram ProducerProduceTimeMs = Metrics.CreateHistogram(
        "kafka_producer_produce_time_ms",
        "Producer ProduceAsync duration in milliseconds (delivery/ack completion time)",
        new HistogramConfiguration
        {
            // Same buckets for producer time
            Buckets = Histogram.ExponentialBuckets(start: 1, factor: 2, count: 14)
        });

    private long _messageCount = 0;
    private long _errorCount = 0;
    private DateTime _lastReportTime = DateTime.UtcNow;
    private readonly List<double> _latencies = new();
    private Task? _workerTask;
    private CancellationTokenSource? _workerCts;

    public KafkaWorker(ILogger<KafkaWorker> logger, KafkaSettings settings)
    {
        _logger = logger;
        _settings = settings;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using (_logger.BeginScope(new Dictionary<string, object>
        {
            ["WorkerMode"] = _settings.Mode,
            ["WorkerTopic"] = _settings.Topic,
            ["WorkerBrokers"] = _settings.Brokers,
            ["WorkerGroup"] = _settings.ConsumerGroup,
            ["WorkerAcks"] = _settings.Acks
        }))
        {
            _logger.LogInformation("Starting Kafka worker");

            // Create a linked cancellation token source
            _workerCts = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);

            // Start the worker in a background task without blocking the web host
            _workerTask = Task.Run(async () =>
            {
                if (_settings.Mode.ToLower() == "producer")
                {
                    await RunProducer(_workerCts.Token);
                }
                else if (_settings.Mode.ToLower() == "consumer")
                {
                    await RunConsumer(_workerCts.Token);
                }
                else
                {
                    _logger.LogError("Invalid mode: {Mode}. Use 'producer' or 'consumer'", _settings.Mode);
                }
            }, stoppingToken);
            await _workerTask;
        }
    }

    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        _logger.LogInformation("Stopping Kafka worker");
        _workerCts?.Cancel();
        if (_workerTask != null)
        {
            await _workerTask.WaitAsync(TimeSpan.FromSeconds(5), cancellationToken);
        }

        await base.StopAsync(cancellationToken);
    }

    private async Task RunProducer(CancellationToken stoppingToken)
    {
        var clientId = $"producer-{Guid.NewGuid()}";

        _logger.LogInformation("Starting producer");

        var config = new ProducerConfig
        {
            BootstrapServers = _settings.Brokers,
            ClientId = clientId,
            Acks = ParseAcks(_settings.Acks),
            LingerMs = 5,
            BatchSize = 16384
        };

        using var producer = new ProducerBuilder<Null, string>(config).Build();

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

                var sw = Stopwatch.StartNew();
                var deliveryResult = await producer.ProduceAsync(_settings.Topic, message, stoppingToken);
                sw.Stop();
                ProducerProduceTimeMs.Observe(sw.Elapsed.TotalMilliseconds);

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

    private static Acks ParseAcks(string? value)
    {
        var normalized = (value ?? string.Empty).Trim().ToLowerInvariant();
        return normalized switch
        {
            "all" => Acks.All,
            "leader" => Acks.Leader,
            "none" => Acks.None,
            "0" => Acks.None,
            "-1" => Acks.All,
            "1" => Acks.Leader,
            _ => Acks.All
        };
    }

    private async Task RunConsumer(CancellationToken stoppingToken)
    {
        var clientId = $"consumer-{Guid.NewGuid()}";

        _logger.LogInformation("Starting consumer");

        var config = new ConsumerConfig
        {
            BootstrapServers = _settings.Brokers,
            GroupId = _settings.ConsumerGroup,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = true,
            ClientId = clientId,
            EnableAutoOffsetStore = true,
            StatisticsIntervalMs = 5000
        };

        using var consumer = new ConsumerBuilder<Ignore, string>(config).Build();
        consumer.Subscribe(_settings.Topic);

        var timer = new Timer(ReportMetrics, null, TimeSpan.Zero, TimeSpan.FromSeconds(10));

        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    var consumeResult = consumer.Consume(stoppingToken);

                    if (consumeResult.Message != null)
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
                        }
                    }
                }
                catch (ConsumeException ex)
                {
                    Interlocked.Increment(ref _errorCount);
                    ErrorsTotal.Inc();

                    _logger.LogError(ex, "Error consuming message: Topic={ErrorTopic}, Partition={ErrorPartition}, Offset={ErrorOffset}",
                        ex.ConsumerRecord?.Topic, ex.ConsumerRecord?.Partition, ex.ConsumerRecord?.Offset);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
                catch (Exception ex)
                {
                    Interlocked.Increment(ref _errorCount);
                    ErrorsTotal.Inc();
                    _logger.LogError(ex, "Unexpected error");
                }
            }
        }
        finally
        {
            timer?.Dispose();
            consumer.Close();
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
}

public class Program
{
    public static void Main(string[] args)
    {
        // Read configuration first
        var configuration = new ConfigurationBuilder()
            .AddJsonFile("appsettings.json")
            .AddJsonFile($"appsettings.{Environment.GetEnvironmentVariable("ASPNETCORE_ENVIRONMENT") ?? "Production"}.json", true)
            .AddEnvironmentVariables()
            .AddCommandLine(args) // Add this to properly handle command line args
            .Build();

        // Configure Serilog
        Log.Logger = new LoggerConfiguration()
            .ReadFrom.Configuration(configuration)
            .CreateLogger();

        try
        {
            Log.Information("Starting KafkaTest application");

            var builder = WebApplication.CreateBuilder(args);

            // Use Serilog instead of default logging
            builder.Host.UseSerilog();

            builder.Services.AddControllers();

            var kafkaSettings = builder.Configuration.GetSection("Kafka").Get<KafkaSettings>();
            builder.Services.AddSingleton(kafkaSettings ?? new KafkaSettings());

            builder.Services.AddHostedService<KafkaWorker>();

            var app = builder.Build();

            app.UseRouting();

            app.UseEndpoints(endpoints =>
            {
                endpoints.MapMetrics();
                endpoints.MapGet("/", async context =>
                {
                    await context.Response.WriteAsync("Metrics available at /metrics");
                });
            });

            app.Run();
        }
        catch (Exception ex)
        {
            Log.Fatal(ex, "Application terminated unexpectedly");
        }
        finally
        {
            Log.CloseAndFlush();
        }
    }
}
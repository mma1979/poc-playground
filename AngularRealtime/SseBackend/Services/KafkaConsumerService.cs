using System.Threading.Channels;
using Confluent.Kafka;
using Microsoft.Extensions.Options;

namespace SseBackend.Services;

public class KafkaConsumerService : BackgroundService
{
    private readonly Channel<string> _channel = Channel.CreateUnbounded<string>();
    private readonly KafkaOptions _opts;

    public KafkaConsumerService(IOptions<KafkaOptions> opts) => _opts = opts.Value;

    public IAsyncEnumerable<string> Stream(CancellationToken ct) => _channel.Reader.ReadAllAsync(ct);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var cfg = new ConsumerConfig
        {
            BootstrapServers = _opts.BootstrapServers,
            GroupId = _opts.ConsumerGroup ?? "sse-consumer",
            AutoOffsetReset = AutoOffsetReset.Earliest
        };

        using var consumer = new ConsumerBuilder<Ignore, string>(cfg).Build();
        consumer.Subscribe(_opts.Topic);

        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                var cr = consumer.Consume(stoppingToken);
                await _channel.Writer.WriteAsync(cr.Message.Value, stoppingToken);
            }
        }
        catch (OperationCanceledException)
        {
            consumer.Close();
        }
    }
}
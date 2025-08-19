using Confluent.Kafka;
using Microsoft.AspNetCore.SignalR;
using Microsoft.Extensions.Options;
using SignalrBackend.Hubs;

namespace SignalrBackend.Services;

public class KafkaConsumerService : BackgroundService
{
    private readonly IHubContext<KafkaHub> _hub;
    private readonly KafkaOptions _opts;

    public KafkaConsumerService(IHubContext<KafkaHub> hub, IOptions<KafkaOptions> opts)
    {
        _hub = hub;
        _opts = opts.Value;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var config = new ConsumerConfig
        {
            BootstrapServers = _opts.BootstrapServers,
            GroupId = _opts.ConsumerGroup ?? "signalr-consumer",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = true
        };

        using var consumer = new ConsumerBuilder<Ignore, string>(config).Build();
        consumer.Subscribe(_opts.Topic);

        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                var cr = consumer.Consume(stoppingToken);
                var value = cr.Message.Value;
                await _hub.Clients.All.SendAsync("ReceiveMessage", value, stoppingToken);
            }
        }
        catch (OperationCanceledException)
        {
            consumer.Close();
        }
    }
}
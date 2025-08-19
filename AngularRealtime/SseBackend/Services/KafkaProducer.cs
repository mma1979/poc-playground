using Confluent.Kafka;
using Microsoft.Extensions.Options;

namespace SseBackend.Services;

public class KafkaProducer
{
    private readonly IProducer<Null, string> _producer;
    private readonly string _topic;

    public KafkaProducer(IOptions<KafkaOptions> opts)
    {
        _topic = opts.Value.Topic!;
        _producer = new ProducerBuilder<Null, string>(
            new ProducerConfig { BootstrapServers = opts.Value.BootstrapServers }
        ).Build();
    }

    public Task ProduceAsync(string v, CancellationToken ct = default)
        => _producer.ProduceAsync(_topic, new Message<Null, string> { Value = v }, ct);
}

public class KafkaOptions
{
    public string? BootstrapServers { get; set; }
    public string? Topic { get; set; }
    public string? ConsumerGroup { get; set; }
}
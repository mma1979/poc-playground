using Confluent.Kafka;
using Microsoft.Extensions.Options;

namespace SignalrBackend.Services;

public class KafkaProducer
{
    private readonly IProducer<Null, string> _producer;
    private readonly string _topic;

    public KafkaProducer(IOptions<KafkaOptions> opts)
    {
        _topic = opts.Value.Topic!;
        var config = new ProducerConfig
        {
            BootstrapServers = opts.Value.BootstrapServers
        };
        _producer = new ProducerBuilder<Null, string>(config).Build();
    }

    public Task ProduceAsync(string value, CancellationToken ct = default)
        => _producer.ProduceAsync(_topic, new Message<Null, string> { Value = value }, ct);
}

public class KafkaOptions
{
    public string? BootstrapServers { get; set; }
    public string? Topic { get; set; }
    public string? ConsumerGroup { get; set; }
}
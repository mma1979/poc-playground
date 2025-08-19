using System.Text;
using Microsoft.AspNetCore.Mvc;
using SseBackend.Services;

namespace SseBackend.Controllers;

[ApiController]
[Route("api/kafka")]
public class KafkaSseController : ControllerBase
{
    private readonly KafkaConsumerService _consumer;

    public KafkaSseController(KafkaConsumerService consumer) => _consumer = consumer;

    [HttpGet("stream")]
    public async Task Stream(CancellationToken ct)
    {
        Response.Headers.ContentType = "text/event-stream";
        await foreach (var msg in _consumer.Stream(ct))
        {
            var data = $"data: {msg}\n\n";
            var bytes = Encoding.UTF8.GetBytes(data);
            await Response.Body.WriteAsync(bytes, ct);
            await Response.Body.FlushAsync(ct);
        }
    }
}
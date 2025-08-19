using Microsoft.AspNetCore.Mvc;
using SignalrBackend.Services;

namespace SignalrBackend.Controllers;

[ApiController]
[Route("api/[controller]")]
public class ProduceController : ControllerBase
{
    private readonly KafkaProducer _producer;

    public ProduceController(KafkaProducer producer) => _producer = producer;

    public record ProduceDto(string message);

    [HttpPost]
    public async Task<IActionResult> Post([FromBody] ProduceDto dto, CancellationToken ct)
    {
        await _producer.ProduceAsync(dto.message, ct);
        return Ok(new { status = "queued", dto.message });
    }
}
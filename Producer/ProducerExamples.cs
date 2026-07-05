using RabbitMQ.Client;
using System.Text;

namespace Producer;

public sealed class ProducerExamples
{
    private readonly ConnectionFactory _factory = new()
    {
        HostName = "localhost",
        UserName = "admin",
        Password = "admin123"
    };

    public async Task HelloWorldProducer()
    {
        await using var connection = await _factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        await channel.QueueDeclareAsync(
            queue: "hello",
            durable: true,
            exclusive: false,
            autoDelete: false);

        Console.Write("Message: ");
        var message = Console.ReadLine();

        var body = Encoding.UTF8.GetBytes(message ?? string.Empty);

        await channel.BasicPublishAsync(
            exchange: string.Empty,
            routingKey: "hello",
            body: body);

        Console.WriteLine($"[x] Sent: {message}");
    }
}
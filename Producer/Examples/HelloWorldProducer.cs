using RabbitMQ.Client;
using System.Text;
namespace Producer.Examples;

internal class HelloWorldProducer : IProducerExample
{
    public string Name => "Hello World Producer";
    public async Task ExecuteAsync()
    {
        await using var connection = await RabbitMqSettings.Factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        await channel.QueueDeclareAsync(
            queue: "hello",
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: new Dictionary<string, object?>
            {
                ["x-queue-type"] = "quorum"
            });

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

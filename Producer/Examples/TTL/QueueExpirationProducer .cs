using RabbitMQ.Client;
using System.Text;

namespace Producer.Examples.TTL;

internal class QueueExpirationProducer : IProducerExample
{
    public string Name => "Queue Expiration Producer";

    public async Task ExecuteAsync()
    {
        await using var connection = await RabbitMqSettings.Factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        await channel.ExchangeDeclareAsync(
            exchange: "chat.exchange",
            type: ExchangeType.Direct,
            durable: true);

        while (true)
        {
            Console.Write("\nMessage (q to quit): ");

            var message = Console.ReadLine();

            if (message?.Equals("q", StringComparison.OrdinalIgnoreCase) == true)
                break;

            var body = Encoding.UTF8.GetBytes(message);

            await channel.BasicPublishAsync(
                exchange: "chat.exchange",
                routingKey: "chat",
                body: body);

            Console.WriteLine($"[x] Sent: {message}");
        }
    }
}
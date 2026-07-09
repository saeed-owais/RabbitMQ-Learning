using RabbitMQ.Client;
using System.Text;

namespace Producer.Examples.TTL;

internal class MessageTtlProducer : IProducerExample
{
    public string Name => "Message TTL Producer";

    public async Task ExecuteAsync()
    {
        await using var connection = await RabbitMqSettings.Factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        await channel.ExchangeDeclareAsync(
            exchange: "session.exchange",
            type: ExchangeType.Direct,
            durable: true);

        while (true)
        {
            Console.Write("\nSession Id (q to quit): ");

            var sessionId = Console.ReadLine();

            if (sessionId?.Equals("q", StringComparison.OrdinalIgnoreCase) == true)
                break;

            Console.Write("TTL (seconds): ");

            if (!int.TryParse(Console.ReadLine(), out int seconds))
                continue;

            var properties = new BasicProperties
            {
                Expiration = TimeSpan
                    .FromSeconds(seconds)
                    .TotalMilliseconds
                    .ToString()
            };

            var body = Encoding.UTF8.GetBytes(sessionId);

            await channel.BasicPublishAsync(
                exchange: "session.exchange",
                routingKey: "session",
                mandatory: false,
                basicProperties: properties,
                body: body);

            Console.WriteLine($"[x] Sent: {sessionId} (TTL = {seconds}s)");
        }
    }
}
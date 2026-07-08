using RabbitMQ.Client;
using System.Text;

namespace Producer.Examples;

internal class TopicExchangeProducer : IProducerExample
{
    public string Name => "Topic Exchange Producer";

    public async Task ExecuteAsync()
    {
        await using var connection = await RabbitMqSettings.Factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        await channel.ExchangeDeclareAsync(
            exchange: "topic_logs",
            type: ExchangeType.Topic,
            durable: true,
            autoDelete: false);

        string[] routingKeys =
        [
            "user.created",
            "user.updated",
            "user.deleted",
            "order.created",
            "order.paid",
            "order.cancelled"
        ];

        while (true)
        {
            Console.Write("\nMessage (q to quit): ");

            var message = Console.ReadLine();

            if (message?.Equals("q", StringComparison.OrdinalIgnoreCase) == true)
                break;

            Console.WriteLine("\n========== Routing Keys ==========");

            for (int i = 0; i < routingKeys.Length; i++)
            {
                Console.WriteLine($"{i + 1}. {routingKeys[i]}");
            }

            Console.Write("\nChoose Routing Key: ");

            if (!int.TryParse(Console.ReadLine(), out int choice))
                continue;

            if (choice < 1 || choice > routingKeys.Length)
                continue;

            var routingKey = routingKeys[choice - 1];

            var body = Encoding.UTF8.GetBytes(message);

            await channel.BasicPublishAsync(
                exchange: "topic_logs",
                routingKey: routingKey,
                body: body);

            Console.WriteLine($"[x] Sent [{routingKey}] : {message}");
        }
    }
}
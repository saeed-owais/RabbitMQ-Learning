using RabbitMQ.Client;
using System.Text;

namespace Producer.Examples.PriorityQueue;

internal class PriorityQueueProducer : IProducerExample
{
    public string Name => "Priority Queue Producer";

    public async Task ExecuteAsync()
    {
        await using var connection = await RabbitMqSettings.Factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        await channel.ExchangeDeclareAsync(
            exchange: "orders.exchange",
            type: ExchangeType.Direct,
            durable: true);

        await channel.QueueDeclareAsync(
            queue: "priority-orders.queue",
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: new Dictionary<string, object?>
            {
                ["x-max-priority"] = 10
            });

        await channel.QueueBindAsync(
            queue: "priority-orders.queue",
            exchange: "orders.exchange",
            routingKey: "orders");

        while (true)
        {
            Console.Write("\nMessage (q to quit): ");

            var message = Console.ReadLine();

            if (message?.Equals("q", StringComparison.OrdinalIgnoreCase) == true)
                break;

            byte priority;

            while (true)
            {
                Console.Write("Priority (0-10): ");

                if (byte.TryParse(Console.ReadLine(), out priority) && priority <= 10)
                    break;

                Console.WriteLine("Invalid priority.");
            }

            var properties = new BasicProperties
            {
                Priority = priority
            };

            var body = Encoding.UTF8.GetBytes(message);

            await channel.BasicPublishAsync(
                exchange: "orders.exchange",
                routingKey: "orders",
                mandatory: false,
                basicProperties: properties,
                body: body);

            Console.ForegroundColor = ConsoleColor.Yellow;
            Console.WriteLine($"[x] Sent: '{message}' (Priority: {priority})");
            Console.ResetColor();
        }
    }
}
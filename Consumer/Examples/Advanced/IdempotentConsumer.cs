using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;

namespace Consumer.Examples.Advanced;

internal sealed class IdempotentConsumer : IConsumerExample
{
    public string Name => "Idempotent Consumer";

    private static readonly HashSet<int> ProcessedOrders = new();

    public async Task ExecuteAsync()
    {
        await using var connection = await RabbitMqSettings.Factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        await channel.QueueDeclareAsync(
            queue: "orders.idempotent",
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: new Dictionary<string, object?>
            {
                ["x-queue-type"] = "quorum"
            });

        await channel.BasicQosAsync(
            prefetchSize: 0,
            prefetchCount: 1,
            global: false);

        var consumer = new AsyncEventingBasicConsumer(channel);

        consumer.ReceivedAsync += async (_, ea) =>
        {
            var message = Encoding.UTF8.GetString(ea.Body.Span);

            if (!int.TryParse(message, out var orderId))
            {
                Console.ForegroundColor = ConsoleColor.Red;
                Console.WriteLine($"Invalid Order Id: {message}");
                Console.ResetColor();

                await channel.BasicAckAsync(ea.DeliveryTag, false);
                return;
            }

            if (ProcessedOrders.Contains(orderId))
            {
                Console.ForegroundColor = ConsoleColor.DarkYellow;
                Console.WriteLine($"Duplicate Order #{orderId} -> Ignored");
                Console.ResetColor();

                await channel.BasicAckAsync(ea.DeliveryTag, false);
                return;
            }

            Console.ForegroundColor = ConsoleColor.Yellow;
            Console.WriteLine($"Processing Order #{orderId}...");
            Console.ResetColor();

            // Simulate Business Logic
            await Task.Delay(2000);

            Console.ForegroundColor = ConsoleColor.Cyan;
            Console.WriteLine($"Charging customer for Order #{orderId}");
            Console.ResetColor();

            ProcessedOrders.Add(orderId);

            Console.ForegroundColor = ConsoleColor.Green;
            Console.WriteLine($"Order #{orderId} Completed");
            Console.ResetColor();

            Console.WriteLine();

            await channel.BasicAckAsync(
                deliveryTag: ea.DeliveryTag,
                multiple: false);
        };

        await channel.BasicConsumeAsync(
            queue: "orders.idempotent",
            autoAck: false,
            consumer: consumer);

        Console.WriteLine("Waiting for orders...");
        Console.ReadLine();
    }
}
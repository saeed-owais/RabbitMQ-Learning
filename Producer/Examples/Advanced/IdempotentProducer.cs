using RabbitMQ.Client;
using System.Text;

namespace Producer.Examples.Advanced;

internal sealed class IdempotentProducer : IProducerExample
{
    public string Name => "Idempotent Producer";

    public async Task ExecuteAsync()
    {
        await using var connection = await RabbitMqSettings.Factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        var orders = new[] { 101, 102, 101, 103, 104, 102, 105, 101, 106, 103 };

        foreach (var orderId in orders)
        {
            var message = orderId.ToString();

            await channel.BasicPublishAsync(
                exchange: "",
                routingKey: "orders.idempotent",
                mandatory: true,
                basicProperties: new BasicProperties
                {
                    Persistent = true
                },
                body: Encoding.UTF8.GetBytes(message));

            Console.ForegroundColor = ConsoleColor.Green;
            Console.WriteLine($"[✓] Published Order {orderId}");
            Console.ResetColor();

            await Task.Delay(500);
        }

        Console.WriteLine();
        Console.WriteLine("All orders published.");
    }
}
using RabbitMQ.Client;
using System.Text;

namespace Producer.Examples.Advanced;

internal sealed class CompetingProducer : IProducerExample
{
    public string Name => "Competing Producer";

    public async Task ExecuteAsync()
    {
        await using var connection = await RabbitMqSettings.Factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        Console.Write("How many orders? ");

        if (!int.TryParse(Console.ReadLine(), out var count) || count <= 0)
        {
            Console.WriteLine("Invalid number.");
            return;
        }

        Console.WriteLine();

        for (var i = 1; i <= count; i++)
        {
            var orderNumber = 1000 + i;
            var message = $"Order #{orderNumber}";

            await channel.BasicPublishAsync(
                exchange: "",
                routingKey: "orders.processing",
                mandatory: true,
                basicProperties: new BasicProperties
                {
                    Persistent = true
                },
                body: Encoding.UTF8.GetBytes(message));

            Console.ForegroundColor = ConsoleColor.Green;
            Console.WriteLine($"[✓] Sent: {message}");
            Console.ResetColor();

            await Task.Delay(200);
        }

        Console.WriteLine();
        Console.WriteLine($"{count} orders published successfully.");
    }
}
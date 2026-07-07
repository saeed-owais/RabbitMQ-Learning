using RabbitMQ.Client;
using System.Text;

namespace Producer.Examples;

internal class DirectExchangeProducer : IProducerExample
{
    public string Name => "Direct Exchange Producer";

    public async Task ExecuteAsync()
    {
        await using var connection = await RabbitMqSettings.Factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        await channel.ExchangeDeclareAsync(
            exchange: "direct_logs",
            type: ExchangeType.Direct,
            durable: true,
            autoDelete: false);

        while (true)
        {
            Console.Write("\nMessage (q to quit): ");

            var message = Console.ReadLine();

            if (message?.Equals("q", StringComparison.OrdinalIgnoreCase) == true)
                break;

            Console.WriteLine("\n========== Severity ==========");

            Console.WriteLine("1. Info");
            Console.WriteLine("2. Warning");
            Console.WriteLine("3. Error");

            Console.Write("\nChoose severity: ");

            if (!int.TryParse(Console.ReadLine(), out var choice))
                continue;

            var severity = choice switch
            {
                1 => "info",
                2 => "warning",
                3 => "error",
                _ => null
            };

            if (severity is null)
            {
                Console.WriteLine("Invalid choice.");
                continue;
            }

            var body = Encoding.UTF8.GetBytes(message);

            await channel.BasicPublishAsync(
                exchange: "direct_logs",
                routingKey: severity,
                body: body);

            Console.WriteLine($"[x] Sent [{severity}] : {message}");
        }
    }
}

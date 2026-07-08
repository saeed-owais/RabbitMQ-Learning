using RabbitMQ.Client;
using System.Text;

namespace Producer.Examples;

internal class DeadLetterQueueProducer : IProducerExample
{
    public string Name => "Dead Letter Queue Producer";
    public async Task ExecuteAsync()
    {
        await using var connection = await RabbitMqSettings.Factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        await channel.ExchangeDeclareAsync(
            "orders.exchange",
            ExchangeType.Direct,
            durable: true);

        while (true)
        {
            Console.Write("\nOrder (q to quit): ");

            var order = Console.ReadLine();

            if (order?.Equals("q", StringComparison.OrdinalIgnoreCase) == true)
                break;

            var body = Encoding.UTF8.GetBytes(order!);

            await channel.BasicPublishAsync(
                exchange: "orders.exchange",
                routingKey: "order",
                body: body);

            Console.WriteLine($"[x] Sent : {order}");
        }
    }
}

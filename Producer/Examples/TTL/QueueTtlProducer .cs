using RabbitMQ.Client;
using System.Text;

namespace Producer.Examples.TTL;


internal class QueueTtlProducer : IProducerExample
{
    public string Name => "Queue TTL Producer";

    public async Task ExecuteAsync()
    {
        await using var connection = await RabbitMqSettings.Factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        await channel.ExchangeDeclareAsync(
            exchange: "discount.exchange",
            type: ExchangeType.Direct,
            durable: true);

        while (true)
        {
            Console.Write("\nDiscount Code (q to quit): ");

            var discountCode = Console.ReadLine();

            if (discountCode?.Equals("q", StringComparison.OrdinalIgnoreCase) == true)
                break;

            var body = Encoding.UTF8.GetBytes(discountCode);

            await channel.BasicPublishAsync(
                exchange: "discount.exchange",
                routingKey: "discount",
                body: body);

            Console.WriteLine($"[x] Sent: {discountCode}");
        }
    }
}
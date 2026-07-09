using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;

namespace Consumer.Examples.TTL;

internal class QueueTtlConsumer : IConsumerExample
{
    public string Name => "Queue TTL Consumer";

    public async Task ExecuteAsync()
    {
        await using var connection = await RabbitMqSettings.Factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        await channel.ExchangeDeclareAsync(
            exchange: "discount.exchange",
            type: ExchangeType.Direct,
            durable: true);

        await channel.QueueDeclareAsync(
            queue: "discount.queue",
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: new Dictionary<string, object?>
            {
                ["x-queue-type"] = "quorum",
                ["x-message-ttl"] = 15000
            });

        await channel.QueueBindAsync(
            queue: "discount.queue",
            exchange: "discount.exchange",
            routingKey: "discount");

        var consumer = new AsyncEventingBasicConsumer(channel);

        consumer.ReceivedAsync += async (_, ea) =>
        {
            var discountCode = Encoding.UTF8.GetString(ea.Body.ToArray());

            Console.ForegroundColor = ConsoleColor.Green;
            Console.WriteLine($"Discount Code: {discountCode}");
            Console.ResetColor();

            await channel.BasicAckAsync(
                deliveryTag: ea.DeliveryTag,
                multiple: false);
        };

        await channel.BasicConsumeAsync(
            queue: "discount.queue",
            autoAck: false,
            consumer: consumer);

        Console.WriteLine("Waiting for discount codes...");
        Console.WriteLine("If no consumer is running, messages expire after 15 seconds.");

        Console.ReadLine();
    }
}
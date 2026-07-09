using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;

namespace Consumer.Examples.TTL;

internal class QueueExpirationConsumer : IConsumerExample
{
    public string Name => "Queue Expiration Consumer";

    public async Task ExecuteAsync()
    {
        await using var connection = await RabbitMqSettings.Factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        await channel.ExchangeDeclareAsync(
            exchange: "chat.exchange",
            type: ExchangeType.Direct,
            durable: true);

        await channel.QueueDeclareAsync(
            queue: "temporary-chat.queue",
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: new Dictionary<string, object?>
            {
                ["x-expires"] = 20000
            });

        await channel.QueueBindAsync(
            queue: "temporary-chat.queue",
            exchange: "chat.exchange",
            routingKey: "chat");

        var consumer = new AsyncEventingBasicConsumer(channel);

        consumer.ReceivedAsync += async (_, ea) =>
        {
            var message = Encoding.UTF8.GetString(ea.Body.ToArray());

            Console.ForegroundColor = ConsoleColor.Green;
            Console.WriteLine($"Received: {message}");
            Console.ResetColor();

            await channel.BasicAckAsync(
                deliveryTag: ea.DeliveryTag,
                multiple: false);
        };

        await channel.BasicConsumeAsync(
            queue: "temporary-chat.queue",
            autoAck: false,
            consumer: consumer);

        Console.WriteLine("Waiting for chat messages...");
        Console.WriteLine("Queue expires after 20 seconds of inactivity.");

        Console.ReadLine();
    }
}
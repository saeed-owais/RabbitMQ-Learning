using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;

namespace Consumer.Examples.TTL;

internal class MessageTtlConsumer : IConsumerExample
{
    public string Name => "Message TTL Consumer";

    public async Task ExecuteAsync()
    {
        await using var connection = await RabbitMqSettings.Factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        await channel.ExchangeDeclareAsync(
            exchange: "session.exchange",
            type: ExchangeType.Direct,
            durable: true);

        await channel.QueueDeclareAsync(
            queue: "session.queue",
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: new Dictionary<string, object?>
            {
                ["x-queue-type"] = "quorum"
            });

        await channel.QueueBindAsync(
            queue: "session.queue",
            exchange: "session.exchange",
            routingKey: "session");

        var consumer = new AsyncEventingBasicConsumer(channel);

        consumer.ReceivedAsync += async (_, ea) =>
        {
            var sessionId = Encoding.UTF8.GetString(ea.Body.ToArray());

            Console.ForegroundColor = ConsoleColor.Green;
            Console.WriteLine($"Session Received: {sessionId}");
            Console.ResetColor();

            await channel.BasicAckAsync(
                deliveryTag: ea.DeliveryTag,
                multiple: false);
        };

        await channel.BasicConsumeAsync(
            queue: "session.queue",
            autoAck: false,
            consumer: consumer);

        Console.WriteLine("Waiting for sessions...");
        Console.WriteLine("Each message has its own TTL.");

        Console.ReadLine();
    }
}
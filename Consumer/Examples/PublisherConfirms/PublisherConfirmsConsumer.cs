using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;

namespace Consumer.Examples.PublisherConfirms;

internal class PublisherConfirmsConsumer : IConsumerExample
{
    public string Name => "Publisher Confirms Consumer";

    public async Task ExecuteAsync()
    {
        await using var connection = await RabbitMqSettings.Factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        await channel.ExchangeDeclareAsync(
            exchange: "confirm.exchange",
            type: ExchangeType.Direct,
            durable: true);

        await channel.QueueDeclareAsync(
            queue: "confirm.queue",
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: new Dictionary<string, object?>
            {
                ["x-queue-type"] = "quorum"
            });

        await channel.QueueBindAsync(
            queue: "confirm.queue",
            exchange: "confirm.exchange",
            routingKey: "confirm");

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
            queue: "confirm.queue",
            autoAck: false,
            consumer: consumer);

        Console.WriteLine("Waiting for messages...");
        Console.ReadLine();
    }
}
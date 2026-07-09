using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;

namespace Consumer.Examples.PriorityQueue;

internal class PriorityQueueConsumer : IConsumerExample
{
    public string Name => "Priority Queue Consumer";

    public async Task ExecuteAsync()
    {
        await using var connection = await RabbitMqSettings.Factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        await channel.ExchangeDeclareAsync(
            exchange: "orders.exchange",
            type: ExchangeType.Direct,
            durable: true);

        await channel.QueueDeclareAsync(
            queue: "priority-orders.queue",
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: new Dictionary<string, object?>
            {
                ["x-max-priority"] = 10
            });

        await channel.QueueBindAsync(
            queue: "priority-orders.queue",
            exchange: "orders.exchange",
            routingKey: "orders");

        var consumer = new AsyncEventingBasicConsumer(channel);

        consumer.ReceivedAsync += async (_, ea) =>
        {
            var message = Encoding.UTF8.GetString(ea.Body.ToArray());

            Console.ForegroundColor = ConsoleColor.Green;
            Console.WriteLine(
                $"Received: {message} (Priority: {ea.BasicProperties.Priority})");
            Console.ResetColor();

            await channel.BasicAckAsync(
                deliveryTag: ea.DeliveryTag,
                multiple: false);
        };

        await channel.BasicConsumeAsync(
            queue: "priority-orders.queue",
            autoAck: false,
            consumer: consumer);

        Console.WriteLine("Waiting for priority messages...");
        Console.ReadLine();
    }
}
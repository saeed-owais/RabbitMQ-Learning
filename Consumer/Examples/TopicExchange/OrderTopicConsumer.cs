using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;

namespace Consumer.Examples.TopicExchange;

internal class OrderTopicConsumer : IConsumerExample
{
    public string Name => "Order Topic Consumer";

    public async Task ExecuteAsync()
    {
        await using var connection = await RabbitMqSettings.Factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        await channel.ExchangeDeclareAsync(
            "topic_logs",
            ExchangeType.Topic,
            durable: true);

        await channel.QueueDeclareAsync(
            "order_queue",
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: new Dictionary<string, object?>
            {
                ["x-queue-type"] = "quorum"
            });

        await channel.QueueBindAsync(
            "order_queue",
            "topic_logs",
            "order.*");

        await channel.BasicQosAsync(0, 1, false);

        var consumer = new AsyncEventingBasicConsumer(channel);

        consumer.ReceivedAsync += async (_, ea) =>
        {
            Console.WriteLine($"[ORDER] [{ea.RoutingKey}] {Encoding.UTF8.GetString(ea.Body.ToArray())}");

            await channel.BasicAckAsync(ea.DeliveryTag, false);
        };

        await channel.BasicConsumeAsync(
            "order_queue",
            false,
            consumer);

        Console.ReadLine();
    }
}
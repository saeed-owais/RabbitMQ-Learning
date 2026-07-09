using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;

namespace Consumer.Examples.TopicExchange;

internal class AuditTopicConsumer : IConsumerExample
{
    public string Name => "Audit Topic Consumer";

    public async Task ExecuteAsync()
    {
        await using var connection = await RabbitMqSettings.Factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        await channel.ExchangeDeclareAsync(
            "topic_logs",
            ExchangeType.Topic,
            durable: true);

        await channel.QueueDeclareAsync(
            "audit_queue",
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: new Dictionary<string, object?>
            {
                ["x-queue-type"] = "quorum"
            });

        await channel.QueueBindAsync(
            "audit_queue",
            "topic_logs",
            "#");

        await channel.BasicQosAsync(0, 1, false);

        var consumer = new AsyncEventingBasicConsumer(channel);

        consumer.ReceivedAsync += async (_, ea) =>
        {
            Console.WriteLine($"[AUDIT] [{ea.RoutingKey}] {Encoding.UTF8.GetString(ea.Body.ToArray())}");

            await channel.BasicAckAsync(ea.DeliveryTag, false);
        };

        await channel.BasicConsumeAsync(
            "audit_queue",
            false,
            consumer);

        Console.ReadLine();
    }
}
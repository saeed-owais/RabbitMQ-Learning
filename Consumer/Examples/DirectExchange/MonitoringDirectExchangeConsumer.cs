using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;

namespace Consumer.Examples.DirectExchange;

internal class MonitoringDirectExchangeConsumer : IConsumerExample
{
    public string Name => "Monitoring Direct Exchange Consumer";

    public async Task ExecuteAsync()
    {
        await using var connection = await RabbitMqSettings.Factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        await channel.ExchangeDeclareAsync(
            exchange: "direct_logs",
            type: ExchangeType.Direct,
            durable: true,
            autoDelete: false);

        await channel.QueueDeclareAsync(
            queue: "monitoring_queue",
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: new Dictionary<string, object?>
            {
                ["x-queue-type"] = "quorum"
            });

        await channel.QueueBindAsync(
            queue: "monitoring_queue",
            exchange: "direct_logs",
            routingKey: "warning");

        await channel.QueueBindAsync(
            queue: "monitoring_queue",
            exchange: "direct_logs",
            routingKey: "error");

        await channel.BasicQosAsync(0, 1, false);

        var consumer = new AsyncEventingBasicConsumer(channel);

        consumer.ReceivedAsync += async (_, ea) =>
        {
            var message = Encoding.UTF8.GetString(ea.Body.ToArray());

            Console.WriteLine($"[MONITOR] [{ea.RoutingKey}] {message}");

            await Task.Delay(1000);

            await channel.BasicAckAsync(ea.DeliveryTag, false);
        };

        await channel.BasicConsumeAsync(
            queue: "monitoring_queue",
            autoAck: false,
            consumer: consumer);

        Console.WriteLine("Waiting for monitoring messages...");
        Console.ReadLine();
    }
}
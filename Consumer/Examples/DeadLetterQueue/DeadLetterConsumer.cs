using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;

namespace Consumer.Examples.DeadLetterQueue;

internal class DeadLetterConsumer : IConsumerExample
{
    public string Name => "Dead Letter Consumer";

    public async Task ExecuteAsync()
    {
        await using var connection = await RabbitMqSettings.Factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        await channel.ExchangeDeclareAsync(
            "orders.dlx",
            ExchangeType.Direct,
            durable: true);

        await channel.QueueDeclareAsync(
            queue: "dead_orders_queue",
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: new Dictionary<string, object?>
            {
                ["x-queue-type"] = "quorum"
            });

        await channel.QueueBindAsync(
            "dead_orders_queue",
            "orders.dlx",
            "dead");

        await channel.BasicQosAsync(0, 1, false);

        var consumer = new AsyncEventingBasicConsumer(channel);

        consumer.ReceivedAsync += async (_, ea) =>
        {
            var order = Encoding.UTF8.GetString(ea.Body.ToArray());

            Console.ForegroundColor = ConsoleColor.Red;

            Console.WriteLine($"\n[DLQ] {order}");

            Console.ResetColor();

            await channel.BasicAckAsync(
                ea.DeliveryTag,
                false);
        };

        await channel.BasicConsumeAsync(
            "dead_orders_queue",
            false,
            consumer);

        Console.WriteLine("Waiting for Dead Letters...");

        Console.ReadLine();
    }
}
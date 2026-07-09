using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;

namespace Consumer.Examples.WorkQueue;

internal class NackDropConsumer : IConsumerExample
{
    public string Name => "Nack Drop Consumer";

    public async Task ExecuteAsync()
    {
        await using var connection = await RabbitMqSettings.Factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        await channel.QueueDeclareAsync(
            queue: "nack_drop_queue",
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: new Dictionary<string, object?>
            {
                ["x-queue-type"] = "quorum"
            });

        Console.WriteLine("Nack Drop Consumer is waiting for messages...");

        var consumer = new AsyncEventingBasicConsumer(channel);

        consumer.ReceivedAsync += async (_, ea) =>
        {
            var body = ea.Body.ToArray();
            var message = Encoding.UTF8.GetString(body);
            Console.WriteLine($"[x] Received: {message}");

            // Simulate processing failure
            Console.WriteLine("Processing...");

            await Task.Delay(1000);
            // Nack the message and drop it (do not requeue)
            await channel.BasicNackAsync(
                deliveryTag: ea.DeliveryTag,
                multiple: false,
                requeue: false);

            Console.WriteLine($"[!] Nacked and dropped: {message}");
        };
        await channel.BasicConsumeAsync(
            queue: "nack_drop_queue",
            autoAck: false,
            consumer: consumer);

        Console.WriteLine("Press Enter to exit...");
        Console.ReadLine();
    }

}

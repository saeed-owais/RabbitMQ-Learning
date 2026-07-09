using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;
namespace Consumer.Examples.WorkQueue;

internal class ReliableWorkQueueConsumer : IConsumerExample
{
    public string Name => "Reliable Work Queue Consumer";

    public async Task ExecuteAsync()
    {
        await using var connection = await RabbitMqSettings.Factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        await channel.QueueDeclareAsync(
            queue: "reliable_work_queue",
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: new Dictionary<string, object?>
            {
                ["x-queue-type"] = "quorum"
            });

        Console.WriteLine("Reliable Work Queue Consumer is waiting for messages...");

        var consumer = new AsyncEventingBasicConsumer(channel);

        consumer.ReceivedAsync += async (_, ea) =>
        {
            var body = ea.Body.ToArray();
            var message = Encoding.UTF8.GetString(body);

            Console.WriteLine($"[x] Received: {message}");

            var dots = message.Count(c => c == '.');

            await Task.Delay(dots * 1000);

            Console.WriteLine($"[✓] Finished: {message}");

            await channel.BasicAckAsync(
                deliveryTag: ea.DeliveryTag,
                multiple: false);
        };

        await channel.BasicConsumeAsync(
            queue: "reliable_work_queue",
            autoAck: false,
            consumer: consumer);

        Console.WriteLine("Press Enter to exit...");
        Console.ReadLine();
    }
}

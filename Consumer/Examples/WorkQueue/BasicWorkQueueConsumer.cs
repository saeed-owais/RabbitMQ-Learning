using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;

namespace Consumer.Examples.WorkQueue;

internal class BasicWorkQueueConsumer : IConsumerExample
{
    public string Name => "Basic Work Queue Consumer";
    public async Task ExecuteAsync()
    {
        await using var connection = await RabbitMqSettings.Factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        await channel.QueueDeclareAsync(
            queue: "work_queue",
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: new Dictionary<string, object?>
            {
                ["x-queue-type"] = "quorum"
            });

        Console.Write("Worker Name: ");
        var workerName = Console.ReadLine();
        Console.WriteLine($"[{workerName}] Waiting...");

        var consumer = new AsyncEventingBasicConsumer(channel);

        consumer.ReceivedAsync += async (_, ea) =>
        {
            var body = ea.Body.ToArray();
            var message = Encoding.UTF8.GetString(body);

            Console.WriteLine($"Received: {message}");

            // Fake work
            var dots = message.Count(c => c == '.');

            await Task.Delay(dots * 1000);

            Console.WriteLine($"Finished: {message}");
        };

        await channel.BasicConsumeAsync(
            queue: "work_queue",
            autoAck: true,
            consumer: consumer);

        Console.ReadLine();
    }

}

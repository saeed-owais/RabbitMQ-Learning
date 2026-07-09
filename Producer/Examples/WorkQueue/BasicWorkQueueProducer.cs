using RabbitMQ.Client;
using System.Text;
namespace Producer.Examples.WorkQueue;

internal class BasicWorkQueueProducer : IProducerExample
{
    public string Name => "Basic Work Queue Producer";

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

        while (true)
        {
            Console.Write("Message (q to quit): ");

            var message = Console.ReadLine();

            if (message?.Equals("q", StringComparison.OrdinalIgnoreCase) == true)
                break;

            var body = Encoding.UTF8.GetBytes(message);

            await channel.BasicPublishAsync(
                exchange: string.Empty,
                routingKey: "work_queue",
                body: body);

            Console.WriteLine($"[x] Sent: {message}");
        }

    }

}

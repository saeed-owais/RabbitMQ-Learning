using RabbitMQ.Client;
using System.Text;
namespace Producer.Examples.WorkQueue;

internal class ReliableWorkQueueProducer : IProducerExample
{
    public string Name => "Reliable Work Queue Producer";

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

        var properties = new BasicProperties()
        {
            Persistent = true
        };

        while (true)
        {
            Console.Write("Message (q to quit): ");

            var message = Console.ReadLine();

            if (message?.Equals("q", StringComparison.OrdinalIgnoreCase) == true)
                break;

            await channel.BasicPublishAsync(
                exchange: string.Empty,
                routingKey: "reliable_work_queue",
                mandatory: true,
                basicProperties: properties,
                body: Encoding.UTF8.GetBytes(message));

            Console.WriteLine($"Sent: {message}");
        }
    }

}

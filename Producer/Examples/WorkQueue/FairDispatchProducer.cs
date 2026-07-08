using RabbitMQ.Client;
using System.Text;
namespace Producer.Examples.WorkQueue
{
    internal class FairDispatchProducer : IProducerExample
    {
        public string Name => "Fair Dispatch Producer";

        public async Task ExecuteAsync()
        {
            await using var connection = await RabbitMqSettings.Factory.CreateConnectionAsync();
            await using var channel = await connection.CreateChannelAsync();

            await channel.QueueDeclareAsync(
                queue: "fair_dispatch_queue",
                durable: true,
                exclusive: false,
                autoDelete: false);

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
                    routingKey: "fair_dispatch_queue",
                    mandatory: true,
                    basicProperties: properties,
                    body: Encoding.UTF8.GetBytes(message));

                Console.WriteLine($"Sent: {message}");
            }
        }

    }
}

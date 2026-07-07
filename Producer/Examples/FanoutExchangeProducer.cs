using RabbitMQ.Client;
using System.Text;
namespace Producer.Examples
{
    internal class FanoutExchangeProducer : IProducerExample
    {
        public string Name => "Fanout Exchange Producer";

        public async Task ExecuteAsync()
        {
            await using var connection = await RabbitMqSettings.Factory.CreateConnectionAsync();
            await using var channel = await connection.CreateChannelAsync();
            await channel.ExchangeDeclareAsync(
                exchange: "logs.fanout",
                type: ExchangeType.Fanout,
                durable: true,
                autoDelete: false);
            while (true)
            {
                Console.Write("Message (q to quit): ");
                var message = Console.ReadLine();
                if (message?.Equals("q", StringComparison.OrdinalIgnoreCase) == true)
                    break;
                var body = Encoding.UTF8.GetBytes(message);
                await channel.BasicPublishAsync(
                    exchange: "logs.fanout",
                    routingKey: string.Empty,
                    body: body);
                Console.WriteLine($"Sent: {message}");
            }
        }

    }
}

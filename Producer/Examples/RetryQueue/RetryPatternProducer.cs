using RabbitMQ.Client;
using System.Text;

namespace Producer.Examples.RetryQueue;


internal class RetryPatternProducer : IProducerExample
{
    public string Name => "Retry Pattern Producer";

    public async Task ExecuteAsync()
    {
        await using var connection = await RabbitMqSettings.Factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        await channel.ExchangeDeclareAsync(
            exchange: "upload.exchange",
            type: ExchangeType.Direct,
            durable: true);

        while (true)
        {
            Console.Write("\nFile Name (q to quit): ");

            var fileName = Console.ReadLine();

            if (fileName?.Equals("q", StringComparison.OrdinalIgnoreCase) == true)
                break;

            var body = Encoding.UTF8.GetBytes(fileName!);

            await channel.BasicPublishAsync(
                exchange: "upload.exchange",
                routingKey: "upload",
                body: body);

            Console.WriteLine($"[x] Upload Request Sent : {fileName}");
        }
    }
}
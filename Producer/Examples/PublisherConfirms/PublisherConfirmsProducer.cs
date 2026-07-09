using RabbitMQ.Client;
using System.Text;

namespace Producer.Examples.PublisherConfirms;

internal class PublisherConfirmsProducer : IProducerExample
{
    public string Name => "Publisher Confirms Producer";

    public async Task ExecuteAsync()
    {
        await using var connection = await RabbitMqSettings.Factory.CreateConnectionAsync();

        await using var channel = await connection.CreateChannelAsync(
            new CreateChannelOptions(
                publisherConfirmationsEnabled: true,
                publisherConfirmationTrackingEnabled: true));

        await channel.ExchangeDeclareAsync(
            exchange: "confirm.exchange",
            type: ExchangeType.Direct,
            durable: true);

        channel.BasicReturnAsync += async (_, ea) =>
        {
            var message = Encoding.UTF8.GetString(ea.Body.ToArray());

            Console.ForegroundColor = ConsoleColor.Yellow;
            Console.WriteLine("========== Returned Message ==========");
            Console.WriteLine($"Reply Code : {ea.ReplyCode}");
            Console.WriteLine($"Reply Text : {ea.ReplyText}");
            Console.WriteLine($"Exchange   : {ea.Exchange}");
            Console.WriteLine($"RoutingKey : {ea.RoutingKey}");
            Console.WriteLine($"Message    : {message}");
            Console.ResetColor();

            await Task.CompletedTask;
        };

        while (true)
        {
            Console.Write("\nMessage (q to quit): ");

            var message = Console.ReadLine();

            if (message?.Equals("q", StringComparison.OrdinalIgnoreCase) == true)
                break;

            var body = Encoding.UTF8.GetBytes(message);

            try
            {
                await channel.BasicPublishAsync(
                    exchange: "confirm.exchange",
                    routingKey: "invalid_routing_key",
                    mandatory: true,
                    body: body);

                Console.ForegroundColor = ConsoleColor.Green;
                Console.WriteLine($"[✓] Broker confirmed: {message}");

            }
            catch (Exception ex)
            {
                Console.ForegroundColor = ConsoleColor.Red;
                Console.WriteLine($"[✗] Publish failed: {ex.Message}");
            }
            finally
            {
                Console.ResetColor();
            }
        }
    }
}
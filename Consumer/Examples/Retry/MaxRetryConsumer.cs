using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;

namespace Consumer.Examples.RetryPattern;

internal class MaxRetryConsumer : IConsumerExample
{
    public string Name => "Max Retry Consumer";

    private const int MaxRetries = 3;

    public async Task ExecuteAsync()
    {
        await using var connection = await RabbitMqSettings.Factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        // Exchanges
        await channel.ExchangeDeclareAsync("file.exchange", ExchangeType.Direct, durable: true);
        await channel.ExchangeDeclareAsync("file.retry.exchange", ExchangeType.Direct, durable: true);

        // Main Queue
        await channel.QueueDeclareAsync(
            queue: "file.queue",
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: new Dictionary<string, object?>
            {
                ["x-queue-type"] = "quorum",
                ["x-dead-letter-exchange"] = "file.retry.exchange",
                ["x-dead-letter-routing-key"] = "retry"
            });

        // Retry Queue
        await channel.QueueDeclareAsync(
            queue: "file.retry.queue",
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: new Dictionary<string, object?>
            {
                ["x-queue-type"] = "quorum",
                ["x-message-ttl"] = 5000,
                ["x-dead-letter-exchange"] = "file.exchange",
                ["x-dead-letter-routing-key"] = "upload"
            });

        // Parking Queue
        await channel.QueueDeclareAsync(
            queue: "file.parking.queue",
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: new Dictionary<string, object?>
            {
                ["x-queue-type"] = "quorum"
            });

        // Bindings
        await channel.QueueBindAsync(
            "file.queue",
            "file.exchange",
            "upload");

        await channel.QueueBindAsync(
            "file.retry.queue",
            "file.retry.exchange",
            "retry");

        await channel.BasicQosAsync(0, 1, false);

        var consumer = new AsyncEventingBasicConsumer(channel);

        consumer.ReceivedAsync += async (_, ea) =>
        {
            var fileName = Encoding.UTF8.GetString(ea.Body.ToArray());

            Console.WriteLine($"\nProcessing : {fileName}");

            await Task.Delay(1000);

            if (!fileName.Contains("fail", StringComparison.OrdinalIgnoreCase))
            {
                Console.ForegroundColor = ConsoleColor.Green;
                Console.WriteLine("File uploaded successfully.");
                Console.ResetColor();

                await channel.BasicAckAsync(ea.DeliveryTag, false);
                return;
            }

            int retryCount = GetRetryCount(ea);

            Console.ForegroundColor = ConsoleColor.Yellow;
            Console.WriteLine($"Retry Count = {retryCount}");
            Console.ResetColor();

            if (retryCount >= MaxRetries)
            {
                Console.ForegroundColor = ConsoleColor.Red;
                Console.WriteLine("Maximum retries reached.");
                Console.WriteLine("Moving message to Parking Queue...");
                Console.ResetColor();

                await channel.BasicPublishAsync(
                    exchange: "",
                    routingKey: "file.parking.queue",
                    body: ea.Body);

                await channel.BasicAckAsync(ea.DeliveryTag, false);

                return;
            }

            Console.ForegroundColor = ConsoleColor.Red;
            Console.WriteLine("Upload failed -> Retry after 5 seconds");
            Console.ResetColor();

            await channel.BasicNackAsync(
                ea.DeliveryTag,
                false,
                false);
        };

        await channel.BasicConsumeAsync(
            queue: "file.queue",
            autoAck: false,
            consumer: consumer);

        Console.WriteLine("Waiting for upload requests...");
        Console.ReadLine();
    }

    private static int GetRetryCount(BasicDeliverEventArgs ea)
    {
        if (ea.BasicProperties.Headers is null ||
            !ea.BasicProperties.Headers.TryGetValue("x-death", out var value))
        {
            return 0;
        }

        var deaths = (List<object>)value;
        var death = (Dictionary<string, object>)deaths[0];

        return Convert.ToInt32(death["count"]);
    }
}
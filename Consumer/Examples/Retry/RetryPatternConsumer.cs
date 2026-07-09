using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;

namespace Consumer.Examples.RetryPattern;

internal class RetryPatternConsumer : IConsumerExample
{
    public string Name => "Retry Pattern Consumer";

    public async Task ExecuteAsync()
    {
        await using var connection = await RabbitMqSettings.Factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        // Main Exchange
        await channel.ExchangeDeclareAsync(
            exchange: "upload.exchange",
            type: ExchangeType.Direct,
            durable: true);

        // Retry Exchange
        await channel.ExchangeDeclareAsync(
            exchange: "upload.retry.exchange",
            type: ExchangeType.Direct,
            durable: true);

        // Main Queue
        await channel.QueueDeclareAsync(
            queue: "upload.queue",
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: new Dictionary<string, object?>
            {
                ["x-queue-type"] = "quorum",
                ["x-dead-letter-exchange"] = "upload.retry.exchange",
                ["x-dead-letter-routing-key"] = "retry"
            });

        // Retry Queue
        await channel.QueueDeclareAsync(
            queue: "upload.retry.queue",
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: new Dictionary<string, object?>
            {
                ["x-queue-type"] = "quorum",
                ["x-message-ttl"] = 5000,
                ["x-dead-letter-exchange"] = "upload.exchange",
                ["x-dead-letter-routing-key"] = "upload"
            });

        await channel.QueueBindAsync(
            queue: "upload.queue",
            exchange: "upload.exchange",
            routingKey: "upload");

        await channel.QueueBindAsync(
            queue: "upload.retry.queue",
            exchange: "upload.retry.exchange",
            routingKey: "retry");

        await channel.BasicQosAsync(
            prefetchSize: 0,
            prefetchCount: 1,
            global: false);

        var consumer = new AsyncEventingBasicConsumer(channel);

        consumer.ReceivedAsync += async (_, ea) =>
        {
            var fileName = Encoding.UTF8.GetString(ea.Body.ToArray());

            Console.WriteLine($"\nUploading : {fileName}");

            await Task.Delay(1000);

            if (fileName.Contains("fail", StringComparison.OrdinalIgnoreCase))
            {
                Console.ForegroundColor = ConsoleColor.Red;
                Console.WriteLine("Upload failed -> Retry after 5 seconds");
                Console.ResetColor();

                await channel.BasicNackAsync(
                    deliveryTag: ea.DeliveryTag,
                    multiple: false,
                    requeue: false);

                return;
            }

            Console.ForegroundColor = ConsoleColor.Green;
            Console.WriteLine("Upload completed successfully");
            Console.ResetColor();

            await channel.BasicAckAsync(
                deliveryTag: ea.DeliveryTag,
                multiple: false);
        };

        await channel.BasicConsumeAsync(
            queue: "upload.queue",
            autoAck: false,
            consumer: consumer);

        Console.WriteLine("Waiting for upload requests...");
        Console.WriteLine("Send a file name containing 'fail' to trigger retry.");

        Console.ReadLine();
    }
}
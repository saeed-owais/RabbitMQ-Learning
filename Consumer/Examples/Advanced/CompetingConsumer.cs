using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;

namespace Consumer.Examples.Advanced;

internal sealed class CompetingConsumer : IConsumerExample
{
    public string Name => "Competing Consumer";

    public async Task ExecuteAsync()
    {
        await using var connection = await RabbitMqSettings.Factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        await channel.QueueDeclareAsync(
            queue: "orders.processing",
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: new Dictionary<string, object?>
            {
                ["x-queue-type"] = "quorum"
            });

        await channel.BasicQosAsync(
            prefetchSize: 0,
            prefetchCount: 1,
            global: false);

        Console.Write("Worker Name: ");
        var workerName = Console.ReadLine();

        Console.WriteLine();
        Console.ForegroundColor = ConsoleColor.Green;
        Console.WriteLine($"[{workerName}] Waiting for orders...");
        Console.ResetColor();
        Console.WriteLine();

        var consumer = new AsyncEventingBasicConsumer(channel);

        consumer.ReceivedAsync += async (_, ea) =>
        {
            var message = Encoding.UTF8.GetString(ea.Body.Span);

            var processingTime = Random.Shared.Next(1000, 5000);

            Console.ForegroundColor = ConsoleColor.Yellow;
            Console.WriteLine($"[{workerName}] Started   -> {message}");
            Console.ResetColor();

            Console.WriteLine($"[{workerName}] Processing for {processingTime / 1000.0:F1} sec");

            await Task.Delay(processingTime);

            var shouldFail = Random.Shared.Next(1, 6) == 1;

            if (shouldFail)
            {
                Console.ForegroundColor = ConsoleColor.Red;
                Console.WriteLine($"[{workerName}] Failed    -> {message}");
                Console.WriteLine($"[{workerName}] Requeueing...");
                Console.ResetColor();

                await channel.BasicNackAsync(
                    deliveryTag: ea.DeliveryTag,
                    multiple: false,
                    requeue: true);

                Console.WriteLine();

                return;
            }

            await channel.BasicAckAsync(
                deliveryTag: ea.DeliveryTag,
                multiple: false);

            Console.ForegroundColor = ConsoleColor.Cyan;
            Console.WriteLine($"[{workerName}] Completed -> {message}");
            Console.ResetColor();

            Console.WriteLine();
        };

        await channel.BasicConsumeAsync(
            queue: "orders.processing",
            autoAck: false,
            consumer: consumer);

        Console.WriteLine("Press Enter to stop...");
        Console.ReadLine();
    }
}
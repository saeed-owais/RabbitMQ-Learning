using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Collections.Concurrent;
using System.Text;

namespace Producer.Examples.Rpc;

internal sealed class RpcClient : IProducerExample
{
    public string Name => "RPC Client";

    public async Task ExecuteAsync()
    {
        await using var connection = await RabbitMqSettings.Factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        // Create temporary reply queue
        var replyQueue = await channel.QueueDeclareAsync(
            queue: string.Empty,
            durable: false,
            exclusive: true,
            autoDelete: true);

        var pendingRequests = new ConcurrentDictionary<string, TaskCompletionSource<string>>();

        var consumer = new AsyncEventingBasicConsumer(channel);

        consumer.ReceivedAsync += async (_, ea) =>
        {
            var correlationId = ea.BasicProperties.CorrelationId;

            if (!string.IsNullOrWhiteSpace(correlationId) &&
                pendingRequests.TryRemove(correlationId, out var tcs))
            {
                var response = Encoding.UTF8.GetString(ea.Body.Span);

                tcs.TrySetResult(response);
            }

            await Task.CompletedTask;
        };

        await channel.BasicConsumeAsync(
            queue: replyQueue.QueueName,
            autoAck: true,
            consumer: consumer);

        while (true)
        {
            Console.Write("Enter number (or exit): ");

            var input = Console.ReadLine();

            if (string.Equals(input, "exit", StringComparison.OrdinalIgnoreCase))
                break;

            if (!int.TryParse(input, out _))
            {
                Console.WriteLine("Invalid number.");
                continue;
            }

            var correlationId = Guid.NewGuid().ToString();

            var tcs = new TaskCompletionSource<string>(
                TaskCreationOptions.RunContinuationsAsynchronously);

            pendingRequests[correlationId] = tcs;

            var properties = new BasicProperties
            {
                ReplyTo = replyQueue.QueueName,
                CorrelationId = correlationId,
                Persistent = true
            };

            await channel.BasicPublishAsync(
                exchange: "",
                routingKey: "rpc.requests",
                mandatory: true,
                basicProperties: properties,
                body: Encoding.UTF8.GetBytes(input));

            Console.ForegroundColor = ConsoleColor.DarkGray;
            Console.WriteLine($"Request Sent ({correlationId})");
            Console.ResetColor();

            var response = await tcs.Task;

            Console.ForegroundColor = ConsoleColor.Green;
            Console.WriteLine($"Response = {response}");
            Console.ResetColor();

            Console.WriteLine();
        }
    }
}
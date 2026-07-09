using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;

namespace Consumer.Examples.Rpc;

internal sealed class RpcServer : IConsumerExample
{
    public string Name => "RPC Server";

    public async Task ExecuteAsync()
    {
        await using var connection = await RabbitMqSettings.Factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        await channel.QueueDeclareAsync(
            queue: "rpc.requests",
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

        var consumer = new AsyncEventingBasicConsumer(channel);

        consumer.ReceivedAsync += async (_, ea) =>
        {
            try
            {
                var message = Encoding.UTF8.GetString(ea.Body.Span);

                Console.ForegroundColor = ConsoleColor.Yellow;
                Console.WriteLine($"Request: {message}");
                Console.ResetColor();

                if (!int.TryParse(message, out var number))
                {
                    Console.WriteLine("Invalid number.");

                    await channel.BasicAckAsync(ea.DeliveryTag, false);
                    return;
                }

                // Fake Work
                await Task.Delay(1000);

                var result = (number * number).ToString();

                var properties = new BasicProperties
                {
                    CorrelationId = ea.BasicProperties.CorrelationId
                };

                if (!string.IsNullOrWhiteSpace(ea.BasicProperties.ReplyTo))
                {
                    await channel.BasicPublishAsync(
                        exchange: "",
                        routingKey: ea.BasicProperties.ReplyTo,
                        mandatory: true,
                        basicProperties: properties,
                        body: Encoding.UTF8.GetBytes(result));

                    Console.ForegroundColor = ConsoleColor.Green;
                    Console.WriteLine($"Response: {result}");
                    Console.ResetColor();
                }

                await channel.BasicAckAsync(
                    deliveryTag: ea.DeliveryTag,
                    multiple: false);
            }
            catch (Exception ex)
            {
                Console.WriteLine(ex.Message);

                await channel.BasicNackAsync(
                    deliveryTag: ea.DeliveryTag,
                    multiple: false,
                    requeue: true);
            }
        };

        await channel.BasicConsumeAsync(
            queue: "rpc.requests",
            autoAck: false,
            consumer: consumer);

        Console.WriteLine();
        Console.WriteLine("RPC Server Started...");
        Console.WriteLine("Waiting for requests...");
        Console.WriteLine();

        Console.ReadLine();
    }
}
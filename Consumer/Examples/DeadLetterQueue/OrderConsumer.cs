using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;

namespace Consumer.Examples.DeadLetterQueue;

internal class OrderConsumer : IConsumerExample
{
    public string Name => "Order Consumer";

    public async Task ExecuteAsync()
    {
        await using var connection = await RabbitMqSettings.Factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        await channel.ExchangeDeclareAsync(
            exchange: "orders.exchange",
            type: ExchangeType.Direct,
            durable: true);

        await channel.ExchangeDeclareAsync(
            exchange: "orders.dlx",
            type: ExchangeType.Direct,
            durable: true);

        await channel.QueueDeclareAsync(
            queue: "orders_queue",
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: new Dictionary<string, object?>
            {
                ["x-queue-type"] = "quorum",
                ["x-dead-letter-exchange"] = "orders.dlx",
                ["x-dead-letter-routing-key"] = "dead"
            });

        await channel.QueueBindAsync(
            queue: "orders_queue",
            exchange: "orders.exchange",
            routingKey: "order");

        await channel.BasicQosAsync(
            prefetchSize: 0,
            prefetchCount: 1,
            global: false);

        var consumer = new AsyncEventingBasicConsumer(channel);

        consumer.ReceivedAsync += async (_, ea) =>
        {
            var order = Encoding.UTF8.GetString(ea.Body.ToArray());

            Console.WriteLine($"\nReceived: {order}");
            Console.WriteLine($"DeliveryTag: {ea.DeliveryTag}");

            try
            {
                await Task.Delay(1000);

                if (order.Contains("fail", StringComparison.OrdinalIgnoreCase))
                {
                    Console.ForegroundColor = ConsoleColor.Red;
                    Console.WriteLine("Order processing failed -> Send to DLQ");
                    Console.ResetColor();

                    await channel.BasicNackAsync(
                        deliveryTag: ea.DeliveryTag,
                        multiple: false,
                        requeue: false);
                }
                else
                {
                    Console.ForegroundColor = ConsoleColor.Green;
                    Console.WriteLine("Order processed successfully");
                    Console.ResetColor();

                    await channel.BasicAckAsync(
                        deliveryTag: ea.DeliveryTag,
                        multiple: false);
                }
            }
            catch (Exception ex)
            {
                Console.ForegroundColor = ConsoleColor.Red;
                Console.WriteLine(ex);
                Console.ResetColor();

                await channel.BasicNackAsync(
                    deliveryTag: ea.DeliveryTag,
                    multiple: false,
                    requeue: false);
            }
        };

        await channel.BasicConsumeAsync(
            queue: "orders_queue",
            autoAck: false,
            consumer: consumer);

        Console.WriteLine("Waiting for Orders...");
        Console.WriteLine("Send a message containing 'fail' to move it to the DLQ.");

        Console.ReadLine();
    }
}
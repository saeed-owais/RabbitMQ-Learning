using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;

namespace Consumer.Examples.WorkQueue;

internal class FairDispatchConsumer : IConsumerExample
{
    public string Name => "Fair Dispatch Consumer";

    public async Task ExecuteAsync()
    {
        await using var connection = await RabbitMqSettings.Factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        await channel.QueueDeclareAsync(
           queue: "fair_dispatch_queue",
           durable: true,
           exclusive: false,
           autoDelete: false,
           arguments: new Dictionary<string, object?>
           {
               ["x-queue-type"] = "quorum"
           });

        Console.Write("Worker Name: ");
        var workerName = Console.ReadLine();
        Console.WriteLine($"[{workerName}] Waiting...");

        await channel.BasicQosAsync(
            prefetchSize: 0,
            prefetchCount: 1,
            global: false);

        var consumer = new AsyncEventingBasicConsumer(channel);

        consumer.ReceivedAsync += async (_, ea) =>
        {
            var body = ea.Body.ToArray();
            var message = Encoding.UTF8.GetString(body);

            Console.WriteLine($"[x] Received: {message}");

            var dots = message.Count(c => c == '.');

            await Task.Delay(dots * 1000);

            Console.WriteLine($"[✓] Finished: {message}");

            await channel.BasicAckAsync(
                deliveryTag: ea.DeliveryTag,
                multiple: false);
        };

        await channel.BasicConsumeAsync(
            queue: "fair_dispatch_queue",
            autoAck: false,
            consumer: consumer);

        Console.WriteLine("Press Enter to exit...");
        Console.ReadLine();
    }

}

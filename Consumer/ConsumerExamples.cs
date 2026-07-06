using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;

namespace Consumer;

public sealed class ConsumerExamples
{
    private readonly ConnectionFactory _factory = new()
    {
        HostName = "localhost",
        UserName = "admin",
        Password = "admin123"
    };

    public async Task HelloWorldConsumer()
    {
        await using var connection = await _factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        await channel.QueueDeclareAsync(
            queue: "hello",
            durable: true,
            exclusive: false,
            autoDelete: false);

        var consumer = new AsyncEventingBasicConsumer(channel);

        consumer.ReceivedAsync += async (_, ea) =>
        {
            var body = ea.Body.ToArray();

            var message = Encoding.UTF8.GetString(body);

            Console.WriteLine($"[x] Received: {message}");

            await Task.CompletedTask;
        };

        await channel.BasicConsumeAsync(
            queue: "hello",
            autoAck: true,
            consumer: consumer);

        Console.WriteLine("Waiting for messages...");
        Console.ReadLine();
    }

    public async Task BasicWorkQueueConsumer()
    {
        await using var connection = await _factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        await channel.QueueDeclareAsync(
            queue: "work_queue",
            durable: true,
            exclusive: false,
            autoDelete: false);

        Console.Write("Worker Name: ");
        var workerName = Console.ReadLine();
        Console.WriteLine($"[{workerName}] Waiting...");

        var consumer = new AsyncEventingBasicConsumer(channel);

        consumer.ReceivedAsync += async (_, ea) =>
        {
            var body = ea.Body.ToArray();
            var message = Encoding.UTF8.GetString(body);

            Console.WriteLine($"Received: {message}");

            // Fake work
            var dots = message.Count(c => c == '.');

            await Task.Delay(dots * 1000);

            Console.WriteLine($"Finished: {message}");
        };

        await channel.BasicConsumeAsync(
            queue: "work_queue",
            autoAck: true,
            consumer: consumer);

        Console.ReadLine();
    }
}
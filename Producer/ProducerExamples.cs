using RabbitMQ.Client;
using System.Text;

namespace Producer;

public sealed class ProducerExamples
{
    private readonly ConnectionFactory _factory = new()
    {
        HostName = "localhost",
        UserName = "admin",
        Password = "admin123"
    };

    public async Task HelloWorldProducer()
    {
        await using var connection = await _factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        await channel.QueueDeclareAsync(
            queue: "hello",
            durable: true,
            exclusive: false,
            autoDelete: false);

        Console.Write("Message: ");
        var message = Console.ReadLine();

        var body = Encoding.UTF8.GetBytes(message ?? string.Empty);

        await channel.BasicPublishAsync(
            exchange: string.Empty,
            routingKey: "hello",
            body: body);

        Console.WriteLine($"[x] Sent: {message}");
    }

    public async Task BasicWorkQueueProducer()
    {
        await using var connection = await _factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        await channel.QueueDeclareAsync(
            queue: "work_queue",
            durable: true,
            exclusive: false,
            autoDelete: false);

        while (true)
        {
            Console.Write("Message (exit to quit): ");

            var message = Console.ReadLine();

            if (message?.Equals("exit", StringComparison.OrdinalIgnoreCase) == true)
                break;

            var body = Encoding.UTF8.GetBytes(message);

            await channel.BasicPublishAsync(
                exchange: string.Empty,
                routingKey: "work_queue",
                body: body);

            Console.WriteLine($"[x] Sent: {message}");
        }

    }

    public async Task ReliableWorkQueueProducer()
    {
        await using var connection = await _factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        await channel.QueueDeclareAsync(
            queue: "reliable_work_queue",
            durable: true,
            exclusive: false,
            autoDelete: false);

        var properties = new BasicProperties()
        {
            Persistent = true
        };

        while (true)
        {
            Console.Write("Message (q to quit): ");

            var message = Console.ReadLine();

            if (message?.Equals("q", StringComparison.OrdinalIgnoreCase) == true)
                break;

            await channel.BasicPublishAsync(
                exchange: string.Empty,
                routingKey: "reliable_work_queue",
                mandatory: true,
                basicProperties: properties,
                body: Encoding.UTF8.GetBytes(message));

            Console.WriteLine($"Sent: {message}");
        }
    }

    public async Task NackRequeueProducer()
    {
        await using var connection = await _factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        await channel.QueueDeclareAsync(
            queue: "nack_requeue_queue",
            durable: true,
            exclusive: false,
            autoDelete: false);

        var properties = new BasicProperties()
        {
            Persistent = true
        };

        while (true)
        {
            Console.Write("Message (q to quit): ");
            var message = Console.ReadLine();
            if (message?.Equals("q", StringComparison.OrdinalIgnoreCase) == true)
                break;

            await channel.BasicPublishAsync(
                exchange: string.Empty,
                routingKey: "nack_requeue_queue",
                mandatory: true,
                basicProperties: properties,
                body: Encoding.UTF8.GetBytes(message));

            Console.WriteLine($"Sent: {message}");
        }
    }

    public async Task NackDropProducer()
    {
        await using var connection = await _factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        await channel.QueueDeclareAsync(
            queue: "nack_drop_queue",
            durable: true,
            exclusive: false,
            autoDelete: false);

        var properties = new BasicProperties()
        {
            Persistent = true
        };

        while (true)
        {
            Console.Write("Message (q to quit): ");
            var message = Console.ReadLine();
            if (message?.Equals("q", StringComparison.OrdinalIgnoreCase) == true)
                break;

            await channel.BasicPublishAsync(
                exchange: string.Empty,
                routingKey: "nack_drop_queue",
                mandatory: true,
                basicProperties: properties,
                body: Encoding.UTF8.GetBytes(message));

            Console.WriteLine($"Sent: {message}");
        }
    }

    public async Task DefaultProducer(string queue)
    {
        await using var connection = await _factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        await channel.QueueDeclareAsync(
            queue: queue,
            durable: true,
            exclusive: false,
            autoDelete: false);

        var properties = new BasicProperties()
        {
            Persistent = true
        };

        while (true)
        {
            Console.Write("Message (q to quit): ");

            var message = Console.ReadLine();

            if (message?.Equals("q", StringComparison.OrdinalIgnoreCase) == true)
                break;

            await channel.BasicPublishAsync(
                exchange: string.Empty,
                routingKey: queue,
                mandatory: true,
                basicProperties: properties,
                body: Encoding.UTF8.GetBytes(message));

            Console.WriteLine($"Sent: {message}");
        }
    }
}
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

    public async Task ReliableWorkQueueConsumer()
    {
        await using var connection = await _factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        await channel.QueueDeclareAsync(
            queue: "reliable_work_queue",
            durable: true,
            exclusive: false,
            autoDelete: false);

        Console.WriteLine("Reliable Work Queue Consumer is waiting for messages...");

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
            queue: "reliable_work_queue",
            autoAck: false,
            consumer: consumer);

        Console.WriteLine("Press Enter to exit...");
        Console.ReadLine();
    }

    public async Task NackRequeueConsumer()
    {
        await using var connection = await _factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        await channel.QueueDeclareAsync(
            queue: "nack_requeue_queue",
            durable: true,
            exclusive: false,
            autoDelete: false);

        Console.WriteLine("Nack Requeue Consumer is waiting for messages...");

        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += async (_, ea) =>
        {
            var body = ea.Body.ToArray();
            var message = Encoding.UTF8.GetString(body);
            Console.WriteLine($"[x] Received: {message}");

            // Simulate processing
            await Task.Delay(1000);
            // Nack the message and requeue it
            await channel.BasicNackAsync(
                deliveryTag: ea.DeliveryTag,
                multiple: false,
                requeue: true);

            Console.WriteLine($"[!] Nacked and requeued: {message}");
        };
        await channel.BasicConsumeAsync(
            queue: "nack_requeue_queue",
            autoAck: false,
            consumer: consumer);

        Console.WriteLine("Press Enter to exit...");
        Console.ReadLine();
    }

    public async Task NackDropConsumer()
    {
        await using var connection = await _factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        await channel.QueueDeclareAsync(
            queue: "nack_drop_queue",
            durable: true,
            exclusive: false,
            autoDelete: false);

        Console.WriteLine("Nack Drop Consumer is waiting for messages...");

        var consumer = new AsyncEventingBasicConsumer(channel);

        consumer.ReceivedAsync += async (_, ea) =>
        {
            var body = ea.Body.ToArray();
            var message = Encoding.UTF8.GetString(body);
            Console.WriteLine($"[x] Received: {message}");

            // Simulate processing
            await Task.Delay(1000);
            // Nack the message and drop it (do not requeue)
            await channel.BasicNackAsync(
                deliveryTag: ea.DeliveryTag,
                multiple: false,
                requeue: false);

            Console.WriteLine($"[!] Nacked and dropped: {message}");
        };
        await channel.BasicConsumeAsync(
            queue: "nack_drop_queue",
            autoAck: false,
            consumer: consumer);

        Console.WriteLine("Press Enter to exit...");
        Console.ReadLine();
    }

    public async Task FairDispatchWithBasicQos(string queue)
    {
        await using var connection = await _factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        await channel.QueueDeclareAsync(
           queue: queue,
           durable: true,
           exclusive: false,
           autoDelete: false);

        Console.WriteLine("Fair Dispatch Consumer is waiting for messages...");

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
            queue: queue,
            autoAck: false,
            consumer: consumer);

        Console.WriteLine("Press Enter to exit...");
        Console.ReadLine();
    }
}
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;

namespace Consumer.Examples;

public class HelloWorldConsumer : IConsumerExample
{
    public string Name => "Hello World Consumer";
    public async Task ExecuteAsync()
    {
        await using var connection = await RabbitMqSettings.Factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();
        await channel.QueueDeclareAsync(
            queue: "hello",
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: new Dictionary<string, object?>
            {
                ["x-queue-type"] = "quorum"
            });
        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += async (_, e) =>
        {
            var message = Encoding.UTF8.GetString(e.Body.ToArray());
            Console.WriteLine($"[x] Received: {message}");
            await Task.CompletedTask;
        };
        await channel.BasicConsumeAsync(
            queue: "hello",
            autoAck: true,
            consumer: consumer);
        Console.WriteLine("Hello World Consumer Started");
        Console.ReadLine();
    }
}

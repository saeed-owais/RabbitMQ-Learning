using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;
namespace Consumer.Examples.FanoutExchange;

internal class FanoutEmailConsumer : IConsumerExample
{
    public string Name => "Fanout Email Consumer";

    public async Task ExecuteAsync()
    {
        await using var connection = await RabbitMqSettings.Factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        await channel.ExchangeDeclareAsync(
            exchange: "logs.fanout",
            type: ExchangeType.Fanout,
            durable: true,
            autoDelete: false);

        await channel.QueueDeclareAsync(
            queue: "email_queue",
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: new Dictionary<string, object?>
            {
                ["x-queue-type"] = "quorum"
            });

        await channel.QueueBindAsync(
            queue: "email_queue",
            exchange: "logs.fanout",
            routingKey: "");

        var consumer = new AsyncEventingBasicConsumer(channel);

        consumer.ReceivedAsync += async (_, ea) =>
        {
            var message = Encoding.UTF8.GetString(ea.Body.ToArray());

            Console.WriteLine($"Email Service -> {message}");

            await Task.CompletedTask;
        };

        await channel.BasicConsumeAsync(
            queue: "email_queue",
            autoAck: true,
            consumer: consumer);

        Console.WriteLine("Email Consumer Started");

        Console.ReadLine();
    }

}

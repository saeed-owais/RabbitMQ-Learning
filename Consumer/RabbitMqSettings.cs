using RabbitMQ.Client;

namespace Consumer;

public static class RabbitMqSettings
{
    public static readonly ConnectionFactory Factory = new()
    {
        HostName = "localhost",
        UserName = "admin",
        Password = "admin123",
        VirtualHost = "quorum-demo"
    };
}
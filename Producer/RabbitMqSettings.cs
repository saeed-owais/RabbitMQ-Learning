using RabbitMQ.Client;

namespace Producer;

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
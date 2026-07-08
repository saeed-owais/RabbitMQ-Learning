using Consumer;
using Consumer.Examples;

List<IConsumerExample> examples =
[
    new HelloWorldConsumer(),
    new BasicWorkQueueConsumer(),
    new ReliableWorkQueueConsumer(),
    new NackRequeueConsumer(),
    new NackDropConsumer(),
    new FairDispatchConsumer(),
    new FanoutEmailConsumer(),
    new FanoutLoggingConsumer(),
    new InfoDirectExchangeConsumer(),
    new WarningDirectExchangeConsumer(),
    new ErrorDirectExchangeConsumer(),
    new EmailDirectExchangeConsumer(),
    new MonitoringDirectExchangeConsumer(),
    new UserTopicConsumer(),
    new OrderTopicConsumer(),
    new AuditTopicConsumer(),
    new CreatedTopicConsumer()
];

while (true)
{
    Console.Clear();

    Console.WriteLine("========== RabbitMQ Consumer ==========\n");

    for (int i = 0; i < examples.Count; i++)
    {
        Console.WriteLine($"{i + 1}. {examples[i].Name}");
    }

    Console.WriteLine("0. Exit");
    Console.Write("\nChoose an example: ");

    if (!int.TryParse(Console.ReadLine(), out int choice))
        continue;

    if (choice == 0)
        break;

    if (choice < 1 || choice > examples.Count)
        continue;

    Console.Clear();

    await examples[choice - 1].ExecuteAsync();

    Console.WriteLine("\nPress any key to return...");
    Console.ReadKey();
}
using Consumer;
using Consumer.Examples;
using Consumer.Examples.Advanced;
using Consumer.Examples.DeadLetterQueue;
using Consumer.Examples.DirectExchange;
using Consumer.Examples.FanoutExchange;
using Consumer.Examples.PublisherConfirms;
using Consumer.Examples.RetryPattern;
using Consumer.Examples.Rpc;
using Consumer.Examples.TopicExchange;
using Consumer.Examples.TTL;
using Consumer.Examples.WorkQueue;

List<IConsumerExample> examples =
[
    new HelloWorldConsumer(),
    // Work Queue
    new BasicWorkQueueConsumer(),
    new ReliableWorkQueueConsumer(),
    new NackRequeueConsumer(),
    new NackDropConsumer(),
    new FairDispatchConsumer(),
    // Publish/Subscribe
    new FanoutEmailConsumer(),
    new FanoutLoggingConsumer(),
    // Routing  
    new InfoDirectExchangeConsumer(),
    new WarningDirectExchangeConsumer(),
    new ErrorDirectExchangeConsumer(),
    new EmailDirectExchangeConsumer(),
    new MonitoringDirectExchangeConsumer(),
    // Topics   
    new UserTopicConsumer(),
    new OrderTopicConsumer(),
    new AuditTopicConsumer(),
    new CreatedTopicConsumer(),
    // Dead Letter Queue
    new DeadLetterConsumer(),
    new OrderConsumer(),
    // Retry 
    new RetryPatternConsumer(),
    new MaxRetryConsumer(),
    // TTL  
    new QueueTtlConsumer(),
    new MessageTtlConsumer(),
    // Publisher Confirms   
    new PublisherConfirmsConsumer(),
    // RPC
    new RpcServer(),
    // Competing Consumers
    new CompetingConsumer(),
    // Idempotent Consumer
    new IdempotentConsumer()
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
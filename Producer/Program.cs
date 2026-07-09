using Producer;
using Producer.Examples;
using Producer.Examples.Advanced;
using Producer.Examples.PublisherConfirms;
using Producer.Examples.RetryQueue;
using Producer.Examples.Rpc;
using Producer.Examples.TTL;
using Producer.Examples.WorkQueue;

List<IProducerExample> examples =
[
    new HelloWorldProducer(),
    // Work Queue
    new BasicWorkQueueProducer(),
    new ReliableWorkQueueProducer(),
    new NackRequeueProducer(),
    new NackDropProducer(),
    new FairDispatchProducer(),
    //
    new FanoutExchangeProducer(),
    new DirectExchangeProducer(),
    new TopicExchangeProducer(),
    new DeadLetterQueueProducer(),
    // Retry
    new RetryPatternProducer(),
    new MaxRetryProducer(),
    // TTL
    new QueueTtlProducer(),
    new MessageTtlProducer(),
    // Publisher Confirms
    new PublisherConfirmsProducer(),
    // RPC
    new RpcClient(),
    // Competing Consumers
    new CompetingProducer(),
    // Idempotent Producer
    new IdempotentProducer()
];

while (true)
{
    Console.Clear();

    Console.WriteLine("========== RabbitMQ Producer ==========\n");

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
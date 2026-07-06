using Consumer;

var consumer = new ConsumerExamples();

//await consumer.HelloWorldConsumer();

//await consumer.BasicWorkQueueConsumer();

//await consumer.ReliableWorkQueueConsumer();

await consumer.NackRequeueConsumer();
await consumer.NackDropConsumer();
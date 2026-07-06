using Producer;

var producer = new ProducerExamples();

//await producer.HelloWorldProducer();

//await producer.BasicWorkQueueProducer();

await producer.ReliableWorkQueueProducer();

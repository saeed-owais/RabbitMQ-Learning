using Producer;

var producer = new ProducerExamples();

//await producer.HelloWorldProducer();

//await producer.BasicWorkQueueProducer();

//await producer.ReliableWorkQueueProducer();

//await producer.NackRequeueProducer();

//await producer.NackDropProducer();

await producer.DefaultProducer("fair_dispatch_queue");
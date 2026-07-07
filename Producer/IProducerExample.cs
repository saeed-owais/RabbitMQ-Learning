namespace Producer;

public interface IProducerExample
{
    string Name { get; }

    Task ExecuteAsync();
}
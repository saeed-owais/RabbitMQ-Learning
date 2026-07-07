namespace Consumer;

public interface IConsumerExample
{
    string Name { get; }

    Task ExecuteAsync();
}
static class BrokerConfig
{
    public const int DefaultWorkerThreadCount = 16;
    public const int DefaultMaxMessageSize = 1_048_576;

    public static int WorkerThreadCount { get; } = ReadPositiveInt("KAFKA_WORKER_THREADS", DefaultWorkerThreadCount);

    public static int MaxMessageSize { get; } = ReadPositiveInt("KAFKA_MAX_MESSAGE_SIZE", DefaultMaxMessageSize);

    static int ReadPositiveInt(string name, int defaultValue)
    {
        string? raw = Environment.GetEnvironmentVariable(name);
        return int.TryParse(raw, out int value) && value > 0 ? value : defaultValue;
    }
}

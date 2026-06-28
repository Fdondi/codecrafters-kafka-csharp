static class BrokerConfig
{
    public const int DefaultWorkerThreadCount = 16;
    public const int DefaultMaxMessageSize = 1_048_576;
    public const int DefaultFsyncMinIntervalMs = 50;
    public const int DefaultFsyncMaxIntervalMs = 500;

    public static int WorkerThreadCount { get; } = ReadPositiveInt("KAFKA_WORKER_THREADS", DefaultWorkerThreadCount);

    public static int MaxMessageSize { get; } = ReadPositiveInt("KAFKA_MAX_MESSAGE_SIZE", DefaultMaxMessageSize);

    public static int FsyncMinIntervalMs { get; } = ReadPositiveInt("KAFKA_FSYNC_MIN_INTERVAL_MS", DefaultFsyncMinIntervalMs);

    public static int FsyncMaxIntervalMs { get; } = ReadPositiveInt("KAFKA_FSYNC_MAX_INTERVAL_MS", DefaultFsyncMaxIntervalMs);

    static int ReadPositiveInt(string name, int defaultValue)
    {
        string? raw = Environment.GetEnvironmentVariable(name);
        return int.TryParse(raw, out int value) && value > 0 ? value : defaultValue;
    }
}

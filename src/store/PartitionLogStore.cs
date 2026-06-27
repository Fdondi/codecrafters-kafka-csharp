sealed class PartitionLogStore
{
    public static PartitionLogStore Instance { get; } = new();

    private PartitionLogStore() {}

    public byte[] ReadLog(string topicName, int partitionIndex)
    {
        string logPath = KafkaStorePaths.PartitionLog(topicName, partitionIndex);
        return File.Exists(logPath) ? File.ReadAllBytes(logPath) : [];
    }
}

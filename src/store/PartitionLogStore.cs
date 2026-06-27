using System.Buffers.Binary;

sealed class PartitionLogStore
{
    public static PartitionLogStore Instance { get; } = new();

    private readonly object _lock = new();

    private PartitionLogStore() {}

    public byte[] ReadLog(string topicName, int partitionIndex)
    {
        lock (_lock)
        {
            string logPath = KafkaStorePaths.PartitionLog(topicName, partitionIndex);
            return File.Exists(logPath) ? File.ReadAllBytes(logPath) : [];
        }
    }

    public long AppendRecordBatch(string topicName, int partitionIndex, byte[] recordBatch)
    {
        lock (_lock)
        {
            string logPath = KafkaStorePaths.PartitionLog(topicName, partitionIndex);
            Directory.CreateDirectory(Path.GetDirectoryName(logPath)!);

            long nextOffset = File.Exists(logPath)
                ? KafkaRecordBatch.ComputeNextOffset(File.ReadAllBytes(logPath))
                : 0;

            byte[] batchToWrite = (byte[])recordBatch.Clone();
            BinaryPrimitives.WriteInt64BigEndian(batchToWrite.AsSpan(0, KafkaRecordBatch.BaseOffsetSize), nextOffset);

            using FileStream stream = new(logPath, FileMode.Append, FileAccess.Write, FileShare.Read);
            stream.Write(batchToWrite);

            return nextOffset;
        }
    }
}

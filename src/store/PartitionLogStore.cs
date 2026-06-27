using System.Buffers.Binary;

sealed class PartitionLogStore
{
    private const int BaseOffsetSize = 8;
    private const int BatchLengthSize = 4;
    private const int BatchHeaderPrefixSize = BaseOffsetSize + BatchLengthSize;
    private const int LastOffsetDeltaOffset = 23;

    public static PartitionLogStore Instance { get; } = new();

    private PartitionLogStore() {}

    public byte[] ReadLog(string topicName, int partitionIndex)
    {
        string logPath = KafkaStorePaths.PartitionLog(topicName, partitionIndex);
        return File.Exists(logPath) ? File.ReadAllBytes(logPath) : [];
    }

    public long AppendRecordBatch(string topicName, int partitionIndex, byte[] recordBatch)
    {
        ValidateRecordBatch(recordBatch);

        string logPath = KafkaStorePaths.PartitionLog(topicName, partitionIndex);
        Directory.CreateDirectory(Path.GetDirectoryName(logPath)!);

        long nextOffset = ComputeNextOffset(logPath);

        byte[] batchToWrite = (byte[])recordBatch.Clone();
        BinaryPrimitives.WriteInt64BigEndian(batchToWrite.AsSpan(0, BaseOffsetSize), nextOffset);

        using FileStream stream = new(logPath, FileMode.Append, FileAccess.Write, FileShare.Read);
        stream.Write(batchToWrite);

        return nextOffset;
    }

    static void ValidateRecordBatch(byte[] recordBatch)
    {
        if (recordBatch.Length < BatchHeaderPrefixSize)
            throw new ArgumentException("Record batch is too short to contain a base offset and batch length.", nameof(recordBatch));

        int batchLength = KafkaBinary.ReadInt32BigEndian(recordBatch, BaseOffsetSize);
        if (batchLength <= 0 || BatchHeaderPrefixSize + batchLength > recordBatch.Length)
            throw new ArgumentException("Record batch length does not match its payload.", nameof(recordBatch));
    }

    static long ComputeNextOffset(string logPath)
    {
        if (!File.Exists(logPath))
            return 0;

        return ComputeNextOffset(File.ReadAllBytes(logPath));
    }

    static long ComputeNextOffset(byte[] log)
    {
        long nextOffset = 0;
        int offset = 0;

        while (offset + BatchHeaderPrefixSize <= log.Length)
        {
            long baseOffset = KafkaBinary.ReadInt64BigEndian(log, offset);
            int batchLength = KafkaBinary.ReadInt32BigEndian(log, offset + BaseOffsetSize);

            if (batchLength <= 0 || offset + BatchHeaderPrefixSize + batchLength > log.Length)
                throw new InvalidDataException("Partition log contains a truncated record batch.");

            if (offset + LastOffsetDeltaOffset + 4 > offset + BatchHeaderPrefixSize + batchLength)
                throw new InvalidDataException("Partition log contains a record batch without a last offset delta.");

            int lastOffsetDelta = KafkaBinary.ReadInt32BigEndian(log, offset + LastOffsetDeltaOffset);
            nextOffset = baseOffset + lastOffsetDelta + 1;
            offset += BatchHeaderPrefixSize + batchLength;
        }

        if (offset != log.Length)
            throw new InvalidDataException("Partition log contains trailing bytes after the last record batch.");

        return nextOffset;
    }
}

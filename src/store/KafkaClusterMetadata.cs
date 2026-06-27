sealed class KafkaClusterMetadata
{
    public static KafkaClusterMetadata Instance { get; } = new();

    private const byte RecordBatchMagic = 2;
    private const byte MetadataFrameVersion = 1;
    private const int TopicRecordType = 2;
    private const int PartitionRecordType = 3;
    private const int RecordBatchHeaderSize = 61;

    private readonly object _reloadLock = new();
    private readonly Dictionary<string, StoredTopic> _topicsByName = new(StringComparer.Ordinal);
    private readonly Dictionary<Guid, StoredTopic> _topicsById = [];
    private readonly List<StoredRecordBatch> _recordBatches = [];

    private long? _loadedFileLength;
    private DateTime? _loadedLastWriteUtc;

    private KafkaClusterMetadata() => ReloadFromDisk();

    public IReadOnlyList<StoredRecordBatch> RecordBatches
    {
        get
        {
            EnsureFresh();
            return _recordBatches;
        }
    }

    public bool TryGetTopic(string name, out StoredTopic? topic)
    {
        EnsureFresh();
        return _topicsByName.TryGetValue(name, out topic);
    }

    public bool TryGetTopicById(Guid topicId, out StoredTopic? topic)
    {
        EnsureFresh();
        return _topicsById.TryGetValue(topicId, out topic);
    }

    private void EnsureFresh()
    {
        if (!IsStale())
            return;

        lock (_reloadLock)
        {
            if (!IsStale())
                return;

            ReloadFromDisk();
        }
    }

    private bool IsStale()
    {
        if (!File.Exists(KafkaStorePaths.ClusterMetadataLog))
            return _loadedFileLength != 0;

        FileInfo fileInfo = new(KafkaStorePaths.ClusterMetadataLog);
        return _loadedFileLength != fileInfo.Length
            || _loadedLastWriteUtc != fileInfo.LastWriteTimeUtc;
    }

    private void ReloadFromDisk()
    {
        _topicsByName.Clear();
        _topicsById.Clear();
        _recordBatches.Clear();

        if (!File.Exists(KafkaStorePaths.ClusterMetadataLog))
        {
            _loadedFileLength = 0;
            _loadedLastWriteUtc = null;
            return;
        }

        FileInfo fileInfo = new(KafkaStorePaths.ClusterMetadataLog);
        Parse(File.ReadAllBytes(KafkaStorePaths.ClusterMetadataLog));
        _loadedFileLength = fileInfo.Length;
        _loadedLastWriteUtc = fileInfo.LastWriteTimeUtc;
    }

    private void Parse(byte[] data)
    {
        int offset = 0;
        while (offset + RecordBatchHeaderSize <= data.Length)
        {
            if (!TryParseRecordBatch(data, ref offset, out StoredRecordBatch batch, out int batchEnd))
                break;

            while (offset < batchEnd)
            {
                if (!TryParseRecord(data, ref offset, batchEnd, batch))
                    break;
            }

            _recordBatches.Add(batch);
            offset = batchEnd;
        }
    }

    private static bool TryParseRecordBatch(
        byte[] data,
        ref int offset,
        out StoredRecordBatch batch,
        out int batchEnd)
    {
        batch = null!;
        batchEnd = 0;

        long baseOffset = KafkaBinary.ReadInt64BigEndian(data, ref offset);
        int batchLength = KafkaBinary.ReadInt32BigEndian(data, ref offset);

        if (batchLength <= 0 || offset + batchLength > data.Length)
            return false;

        batchEnd = offset + batchLength;
        int batchStart = offset - 8 - 4;

        if (!KafkaRecordBatch.TryValidate(data, batchStart, batchEnd - batchStart))
            return false;

        int partitionLeaderEpoch = KafkaBinary.ReadInt32BigEndian(data, ref offset);
        byte magic = KafkaBinary.ReadByte(data, ref offset);
        if (magic != RecordBatchMagic)
            return false;

        int crc = KafkaBinary.ReadInt32BigEndian(data, ref offset);
        short attributes = KafkaBinary.ReadInt16BigEndian(data, ref offset);
        int lastOffsetDelta = KafkaBinary.ReadInt32BigEndian(data, ref offset);
        long baseTimestamp = KafkaBinary.ReadInt64BigEndian(data, ref offset);
        long maxTimestamp = KafkaBinary.ReadInt64BigEndian(data, ref offset);
        long producerId = KafkaBinary.ReadInt64BigEndian(data, ref offset);
        short producerEpoch = KafkaBinary.ReadInt16BigEndian(data, ref offset);
        int baseSequence = KafkaBinary.ReadInt32BigEndian(data, ref offset);
        int recordCount = KafkaBinary.ReadInt32BigEndian(data, ref offset);

        batch = new StoredRecordBatch(
            BaseOffset: baseOffset,
            BatchLength: batchLength,
            PartitionLeaderEpoch: partitionLeaderEpoch,
            Magic: magic,
            Crc: crc,
            Attributes: attributes,
            LastOffsetDelta: lastOffsetDelta,
            BaseTimestamp: baseTimestamp,
            MaxTimestamp: maxTimestamp,
            ProducerId: producerId,
            ProducerEpoch: producerEpoch,
            BaseSequence: baseSequence,
            RecordCount: recordCount);

        return true;
    }

    private bool TryParseRecord(byte[] data, ref int offset, int batchEnd, StoredRecordBatch batch)
    {
        if (offset >= batchEnd)
            return false;

        int recordLength = KafkaBinary.ReadSignedVarint(data, ref offset);
        int recordEnd = offset + recordLength;
        if (recordEnd > batchEnd)
            return false;

        byte attributes = KafkaBinary.ReadByte(data, ref offset);
        int timestampDelta = KafkaBinary.ReadSignedVarint(data, ref offset);
        int offsetDelta = KafkaBinary.ReadSignedVarint(data, ref offset);

        int keyLength = KafkaBinary.ReadSignedVarint(data, ref offset);
        if (keyLength > 0)
            KafkaBinary.Skip(data, ref offset, keyLength);

        int valueLength = KafkaBinary.ReadSignedVarint(data, ref offset);
        int? metadataRecordType = null;
        int? metadataRecordVersion = null;

        if (valueLength >= 0)
        {
            int valueStart = offset;
            int valueEnd = valueStart + valueLength;
            ParseMetadataValue(data, valueStart, valueEnd, out metadataRecordType, out metadataRecordVersion);
        }

        batch.Records.Add(new StoredLogRecord(
            Length: recordLength,
            Attributes: attributes,
            TimestampDelta: timestampDelta,
            OffsetDelta: offsetDelta,
            KeyLength: keyLength,
            ValueLength: valueLength,
            MetadataRecordType: metadataRecordType,
            MetadataRecordVersion: metadataRecordVersion));

        offset = recordEnd;
        return true;
    }

    private void ParseMetadataValue(
        byte[] data,
        int valueStart,
        int valueEnd,
        out int? recordType,
        out int? recordVersion)
    {
        recordType = null;
        recordVersion = null;

        int offset = valueStart;
        if (offset >= valueEnd || KafkaBinary.ReadByte(data, ref offset) != MetadataFrameVersion)
            return;

        int type = KafkaBinary.ReadUnsignedVarint(data, ref offset);
        int version = KafkaBinary.ReadUnsignedVarint(data, ref offset);
        recordType = type;
        recordVersion = version;

        switch (type)
        {
            case TopicRecordType:
                ParseTopicRecord(data, ref offset, valueEnd);
                break;
            case PartitionRecordType:
                ParsePartitionRecord(data, ref offset, valueEnd, version);
                break;
        }
    }

    private void ParseTopicRecord(byte[] data, ref int offset, int valueEnd)
    {
        string name = KafkaBinary.ReadCompactString(data, ref offset);
        Guid topicId = KafkaBinary.ReadUuid(data, ref offset);
        KafkaBinary.SkipTagBuffer(data, ref offset);

        StoredTopic topic = new(name, topicId, []);
        _topicsByName[name] = topic;
        _topicsById[topicId] = topic;
    }

    private void ParsePartitionRecord(byte[] data, ref int offset, int valueEnd, int recordVersion)
    {
        int partitionIndex = KafkaBinary.ReadInt32BigEndian(data, ref offset);
        Guid topicId = KafkaBinary.ReadUuid(data, ref offset);
        IReadOnlyList<int> replicas = KafkaBinary.ReadCompactInt32Array(data, ref offset);
        IReadOnlyList<int> isr = KafkaBinary.ReadCompactInt32Array(data, ref offset);
        IReadOnlyList<int> removingReplicas = KafkaBinary.ReadCompactInt32Array(data, ref offset);
        IReadOnlyList<int> addingReplicas = KafkaBinary.ReadCompactInt32Array(data, ref offset);

        int leaderId = KafkaBinary.ReadInt32BigEndian(data, ref offset);
        int leaderEpoch = KafkaBinary.ReadInt32BigEndian(data, ref offset);
        int partitionEpoch = KafkaBinary.ReadInt32BigEndian(data, ref offset);

        IReadOnlyList<Guid> directories = recordVersion >= 1
            ? KafkaBinary.ReadCompactUuidArray(data, ref offset)
            : [];

        KafkaBinary.SkipTagBuffer(data, ref offset);

        if (!_topicsById.TryGetValue(topicId, out StoredTopic? topic))
            return;

        topic.Partitions.Add(new StoredPartition(
            PartitionIndex: partitionIndex,
            LeaderId: leaderId,
            LeaderEpoch: leaderEpoch,
            PartitionEpoch: partitionEpoch,
            ReplicaNodes: replicas,
            IsrNodes: isr,
            RemovingReplicas: removingReplicas,
            AddingReplicas: addingReplicas,
            Directories: directories));
    }
}

record StoredRecordBatch(
    long BaseOffset,
    int BatchLength,
    int PartitionLeaderEpoch,
    byte Magic,
    int Crc,
    short Attributes,
    int LastOffsetDelta,
    long BaseTimestamp,
    long MaxTimestamp,
    long ProducerId,
    short ProducerEpoch,
    int BaseSequence,
    int RecordCount)
{
    public List<StoredLogRecord> Records { get; } = [];
}

record StoredLogRecord(
    int Length,
    byte Attributes,
    int TimestampDelta,
    int OffsetDelta,
    int KeyLength,
    int ValueLength,
    int? MetadataRecordType,
    int? MetadataRecordVersion);

sealed class StoredTopic(string name, Guid topicId, List<StoredPartition> partitions)
{
    public string Name { get; } = name;
    public Guid TopicId { get; } = topicId;
    public List<StoredPartition> Partitions { get; } = partitions;

    public bool HasPartition(int partitionIndex) =>
        Partitions.Any(partition => partition.PartitionIndex == partitionIndex);
}

record StoredPartition(
    int PartitionIndex,
    int LeaderId,
    int LeaderEpoch,
    int PartitionEpoch,
    IReadOnlyList<int> ReplicaNodes,
    IReadOnlyList<int> IsrNodes,
    IReadOnlyList<int> RemovingReplicas,
    IReadOnlyList<int> AddingReplicas,
    IReadOnlyList<Guid> Directories);

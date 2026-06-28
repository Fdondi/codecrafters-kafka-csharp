using System.Buffers.Binary;

readonly record struct PartitionKey(string TopicName, int PartitionIndex);

sealed class LogBatchIndexEntry(long baseOffset, long lastOffset, int fileOffset, int size)
{
    public long BaseOffset { get; } = baseOffset;
    public long LastOffset { get; } = lastOffset;
    public int FileOffset { get; } = fileOffset;
    public int Size { get; } = size;
}

sealed class PartitionLogState
{
    public object Lock { get; } = new();
    public bool Loaded { get; set; }
    public long NextOffset { get; set; }
    public long FileLength { get; set; }
    public List<LogBatchIndexEntry> Batches { get; } = [];
    public bool Dirty { get; set; }
    public string LogPath { get; set; } = "";
    public string CheckpointPath { get; set; } = "";
    public DateTime FirstDirtyUtc { get; set; }
    public DateTime LastFsyncUtc { get; set; }
}

sealed class PartitionLogStore
{
    public const int DefaultFetchMaxBytes = 1_048_576;

    public static PartitionLogStore Instance { get; } = new();

    private readonly object _statesLock = new();
    private readonly Dictionary<PartitionKey, PartitionLogState> _states = new();
    private readonly PartitionSyncFlusher _syncFlusher;

    private PartitionLogStore()
    {
        _syncFlusher = new PartitionSyncFlusher(this);
        _syncFlusher.Start();
    }

    public byte[] ReadLog(string topicName, int partitionIndex, long fetchOffset, int maxBytes)
    {
        if (maxBytes <= 0)
            maxBytes = DefaultFetchMaxBytes;

        PartitionLogState state = GetState(topicName, partitionIndex);
        string logPath = KafkaStorePaths.PartitionLog(topicName, partitionIndex);
        string checkpointPath = KafkaStorePaths.PartitionCheckpoint(topicName, partitionIndex);

        lock (state.Lock)
        {
            EnsureLoaded(state, logPath, checkpointPath);
            return ReadFromLog(logPath, state, fetchOffset, maxBytes);
        }
    }

    public long AppendRecordBatch(string topicName, int partitionIndex, byte[] recordBatch)
    {
        PartitionLogState state = GetState(topicName, partitionIndex);
        string logPath = KafkaStorePaths.PartitionLog(topicName, partitionIndex);
        string checkpointPath = KafkaStorePaths.PartitionCheckpoint(topicName, partitionIndex);

        lock (state.Lock)
        {
            EnsureLoaded(state, logPath, checkpointPath);
            Directory.CreateDirectory(Path.GetDirectoryName(logPath)!);

            long assignedOffset = state.NextOffset;
            int batchSize = KafkaRecordBatch.TotalBatchSize(recordBatch);
            int lastOffsetDelta = KafkaRecordBatch.ReadLastOffsetDelta(recordBatch);
            long lastOffset = assignedOffset + lastOffsetDelta;

            byte[] batchToWrite = (byte[])recordBatch.Clone();
            BinaryPrimitives.WriteInt64BigEndian(batchToWrite.AsSpan(0, KafkaRecordBatch.BaseOffsetSize), assignedOffset);

            int fileOffset = (int)state.FileLength;
            using (FileStream stream = new(logPath, FileMode.Append, FileAccess.Write, FileShare.Read))
                stream.Write(batchToWrite);

            state.Batches.Add(new LogBatchIndexEntry(assignedOffset, lastOffset, fileOffset, batchSize));
            state.NextOffset = lastOffset + 1;
            state.FileLength += batchSize;

            PartitionSyncPolicy.MarkDirty(state, logPath, checkpointPath);
            TrySync(state);

            return assignedOffset;
        }
    }

    internal void FlushDirtyPartitions()
    {
        List<PartitionLogState> snapshot;
        lock (_statesLock)
            snapshot = _states.Values.ToList();

        DateTime now = DateTime.UtcNow;
        foreach (PartitionLogState state in snapshot)
        {
            lock (state.Lock)
            {
                if (PartitionSyncPolicy.ShouldSync(state, now))
                    PartitionSyncPolicy.Sync(state);
            }
        }
    }

    static void TrySync(PartitionLogState state)
    {
        if (PartitionSyncPolicy.ShouldSync(state, DateTime.UtcNow))
            PartitionSyncPolicy.Sync(state);
    }

    PartitionLogState GetState(string topicName, int partitionIndex)
    {
        PartitionKey key = new(topicName, partitionIndex);
        lock (_statesLock)
        {
            if (!_states.TryGetValue(key, out PartitionLogState? state))
            {
                state = new PartitionLogState();
                _states[key] = state;
            }

            return state;
        }
    }

    static void EnsureLoaded(PartitionLogState state, string logPath, string checkpointPath)
    {
        if (state.Loaded)
            return;

        if (!File.Exists(logPath))
        {
            state.Loaded = true;
            return;
        }

        long logLength = new FileInfo(logPath).Length;

        if (PartitionLogCheckpoint.TryLoad(checkpointPath, logLength, out PartitionLogCheckpointData? checkpoint)
            && checkpoint is not null)
        {
            ApplyCheckpoint(state, checkpoint);
            state.Loaded = true;
            return;
        }

        byte[] log = File.ReadAllBytes(logPath);
        IReadOnlyList<KafkaRecordBatch.BatchIndexEntry> entries = KafkaRecordBatch.IndexLog(log);

        state.Batches.EnsureCapacity(entries.Count);
        foreach (KafkaRecordBatch.BatchIndexEntry entry in entries)
            state.Batches.Add(new LogBatchIndexEntry(entry.BaseOffset, entry.LastOffset, entry.FileOffset, entry.Size));

        state.NextOffset = entries.Count > 0 ? entries[^1].LastOffset + 1 : 0;
        state.FileLength = log.Length;
        state.Loaded = true;

        PartitionLogCheckpoint.Save(checkpointPath, state, flushToDisk: true);
    }

    static void ApplyCheckpoint(PartitionLogState state, PartitionLogCheckpointData checkpoint)
    {
        state.Batches.Clear();
        state.Batches.EnsureCapacity(checkpoint.Batches.Count);
        foreach (LogBatchIndexEntry batch in checkpoint.Batches)
            state.Batches.Add(batch);

        state.NextOffset = checkpoint.NextOffset;
        state.FileLength = checkpoint.FileLength;
    }

    static byte[] ReadFromLog(string logPath, PartitionLogState state, long fetchOffset, int maxBytes)
    {
        int batchIndex = FindBatchIndex(state.Batches, fetchOffset);
        if (batchIndex < 0)
            return [];

        using FileStream stream = new(logPath, FileMode.Open, FileAccess.Read, FileShare.ReadWrite);
        using MemoryStream result = new(capacity: Math.Min(maxBytes, 4096));
        int remaining = maxBytes;

        for (int index = batchIndex; index < state.Batches.Count && remaining > 0; index++)
        {
            LogBatchIndexEntry batch = state.Batches[index];
            if (batch.Size > remaining)
                break;

            stream.Seek(batch.FileOffset, SeekOrigin.Begin);
            byte[] buffer = new byte[batch.Size];
            stream.ReadExactly(buffer);
            result.Write(buffer);
            remaining -= batch.Size;
        }

        return result.ToArray();
    }

    static int FindBatchIndex(IReadOnlyList<LogBatchIndexEntry> batches, long fetchOffset)
    {
        int low = 0;
        int high = batches.Count - 1;
        int candidate = -1;

        while (low <= high)
        {
            int mid = low + (high - low) / 2;
            if (batches[mid].LastOffset >= fetchOffset)
            {
                candidate = mid;
                high = mid - 1;
            }
            else
                low = mid + 1;
        }

        return candidate;
    }
}

using System.Buffers.Binary;

sealed class PartitionLogCheckpointData(long fileLength, long nextOffset, IReadOnlyList<LogBatchIndexEntry> batches)
{
    public long FileLength { get; } = fileLength;
    public long NextOffset { get; } = nextOffset;
    public IReadOnlyList<LogBatchIndexEntry> Batches { get; } = batches;
}

static class PartitionLogCheckpoint
{
    private const int FormatVersion = 1;
    private static ReadOnlySpan<byte> Magic => "KCHK"u8;

    public static bool TryLoad(string checkpointPath, long logFileLength, out PartitionLogCheckpointData? checkpoint)
    {
        checkpoint = null;

        if (!File.Exists(checkpointPath))
            return false;

        try
        {
            byte[] data = File.ReadAllBytes(checkpointPath);
            if (data.Length < Magic.Length + 4 + 8 + 8 + 4)
                return false;

            if (!data.AsSpan(0, Magic.Length).SequenceEqual(Magic))
                return false;

            int offset = Magic.Length;
            int version = BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset, 4));
            offset += 4;

            if (version != FormatVersion)
                return false;

            long fileLength = BinaryPrimitives.ReadInt64BigEndian(data.AsSpan(offset, 8));
            offset += 8;
            long nextOffset = BinaryPrimitives.ReadInt64BigEndian(data.AsSpan(offset, 8));
            offset += 8;

            if (fileLength != logFileLength)
                return false;

            int batchCount = BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset, 4));
            offset += 4;

            const int batchEntrySize = 8 + 8 + 4 + 4;
            if (batchCount < 0 || data.Length != offset + batchCount * batchEntrySize)
                return false;

            List<LogBatchIndexEntry> batches = new(batchCount);
            for (int index = 0; index < batchCount; index++)
            {
                long baseOffset = BinaryPrimitives.ReadInt64BigEndian(data.AsSpan(offset, 8));
                offset += 8;
                long lastOffset = BinaryPrimitives.ReadInt64BigEndian(data.AsSpan(offset, 8));
                offset += 8;
                int fileOffset = BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset, 4));
                offset += 4;
                int size = BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset, 4));
                offset += 4;

                batches.Add(new LogBatchIndexEntry(baseOffset, lastOffset, fileOffset, size));
            }

            checkpoint = new PartitionLogCheckpointData(fileLength, nextOffset, batches);
            return true;
        }
        catch (IOException)
        {
            return false;
        }
        catch (UnauthorizedAccessException)
        {
            return false;
        }
    }

    public static void Save(string checkpointPath, PartitionLogState state, bool flushToDisk = true)
    {
        byte[] payload = Encode(state);
        string tempPath = checkpointPath + ".tmp";

        Directory.CreateDirectory(Path.GetDirectoryName(checkpointPath)!);
        using (FileStream stream = new(tempPath, FileMode.Create, FileAccess.Write, FileShare.None))
        {
            stream.Write(payload);
            stream.Flush(flushToDisk);
        }

        File.Move(tempPath, checkpointPath, overwrite: true);
    }

    static byte[] Encode(PartitionLogState state)
    {
        int batchCount = state.Batches.Count;
        byte[] data = new byte[Magic.Length + 4 + 8 + 8 + 4 + batchCount * (8 + 8 + 4 + 4)];
        Magic.CopyTo(data);

        int offset = Magic.Length;
        BinaryPrimitives.WriteInt32BigEndian(data.AsSpan(offset, 4), FormatVersion);
        offset += 4;
        BinaryPrimitives.WriteInt64BigEndian(data.AsSpan(offset, 8), state.FileLength);
        offset += 8;
        BinaryPrimitives.WriteInt64BigEndian(data.AsSpan(offset, 8), state.NextOffset);
        offset += 8;
        BinaryPrimitives.WriteInt32BigEndian(data.AsSpan(offset, 4), batchCount);
        offset += 4;

        foreach (LogBatchIndexEntry batch in state.Batches)
        {
            BinaryPrimitives.WriteInt64BigEndian(data.AsSpan(offset, 8), batch.BaseOffset);
            offset += 8;
            BinaryPrimitives.WriteInt64BigEndian(data.AsSpan(offset, 8), batch.LastOffset);
            offset += 8;
            BinaryPrimitives.WriteInt32BigEndian(data.AsSpan(offset, 4), batch.FileOffset);
            offset += 4;
            BinaryPrimitives.WriteInt32BigEndian(data.AsSpan(offset, 4), batch.Size);
            offset += 4;
        }

        return data;
    }
}

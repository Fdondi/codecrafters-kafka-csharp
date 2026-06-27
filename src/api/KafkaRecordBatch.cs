static class KafkaRecordBatch
{
    public const byte Magic = 2;

    public const int BaseOffsetSize = 8;
    public const int BatchLengthSize = 4;
    public const int HeaderPrefixSize = BaseOffsetSize + BatchLengthSize;
    public const int PartitionLeaderEpochSize = 4;
    public const int MagicSize = 1;
    public const int CrcSize = 4;
    public const int CrcFieldOffset = HeaderPrefixSize + PartitionLeaderEpochSize + MagicSize;
    public const int AttributesOffset = CrcFieldOffset + CrcSize;
    public const int AttributesSize = 2;
    public const int LastOffsetDeltaOffset = AttributesOffset + AttributesSize;
    public const int ChecksumPayloadSizeBeforeAttributes = PartitionLeaderEpochSize + MagicSize + CrcSize;

    public readonly struct BatchIndexEntry(long baseOffset, long lastOffset, int fileOffset, int size)
    {
        public long BaseOffset { get; } = baseOffset;
        public long LastOffset { get; } = lastOffset;
        public int FileOffset { get; } = fileOffset;
        public int Size { get; } = size;
    }

    public static int ReadBatchLength(byte[] data, int offset = 0) =>
        KafkaBinary.ReadInt32BigEndian(data, offset + BaseOffsetSize);

    public static int TotalBatchSize(byte[] data, int offset = 0) =>
        HeaderPrefixSize + ReadBatchLength(data, offset);

    public static int ReadLastOffsetDelta(byte[] data, int offset = 0) =>
        KafkaBinary.ReadInt32BigEndian(data, offset + LastOffsetDeltaOffset);

    public static List<BatchIndexEntry> IndexLog(byte[] log)
    {
        List<BatchIndexEntry> batches = [];
        int offset = 0;

        while (offset + HeaderPrefixSize <= log.Length)
        {
            long baseOffset = KafkaBinary.ReadInt64BigEndian(log, offset);
            int batchLength = KafkaBinary.ReadInt32BigEndian(log, offset + BaseOffsetSize);
            int batchSize = HeaderPrefixSize + batchLength;

            if (batchLength <= 0 || offset + batchSize > log.Length)
                throw new InvalidDataException("Partition log contains a truncated record batch.");

            if (offset + LastOffsetDeltaOffset + 4 > offset + batchSize)
                throw new InvalidDataException("Partition log contains a record batch without a last offset delta.");

            int lastOffsetDelta = KafkaBinary.ReadInt32BigEndian(log, offset + LastOffsetDeltaOffset);
            batches.Add(new BatchIndexEntry(baseOffset, baseOffset + lastOffsetDelta, offset, batchSize));
            offset += batchSize;
        }

        if (offset != log.Length)
            throw new InvalidDataException("Partition log contains trailing bytes after the last record batch.");

        return batches;
    }

    public static bool TryValidate(byte[] recordBatch) =>
        TryValidate(recordBatch, offset: 0, length: recordBatch.Length);

    public static bool TryValidate(byte[] data, int offset, int length)
    {
        if (length < HeaderPrefixSize)
            return false;

        int batchLength = KafkaBinary.ReadInt32BigEndian(data, offset + BaseOffsetSize);
        if (batchLength <= ChecksumPayloadSizeBeforeAttributes
            || HeaderPrefixSize + batchLength > length)
            return false;

        if (data[offset + HeaderPrefixSize + PartitionLeaderEpochSize] != Magic)
            return false;

        int storedCrc = KafkaBinary.ReadInt32BigEndian(data, offset + CrcFieldOffset);
        int checksumStart = offset + AttributesOffset;
        int checksumLength = batchLength - ChecksumPayloadSizeBeforeAttributes;
        int computedCrc = KafkaCrc32C.Compute(data, checksumStart, checksumLength);

        return storedCrc == computedCrc;
    }
}

static class KafkaCrc32C
{
    private static readonly uint[] Table = CreateTable();

    public static int Compute(byte[] buffer, int offset, int length)
    {
        uint crc = 0xFFFFFFFF;
        int end = offset + length;

        for (int index = offset; index < end; index++)
            crc = Table[(crc ^ buffer[index]) & 0xFF] ^ (crc >> 8);

        return (int)(crc ^ 0xFFFFFFFF);
    }

    static uint[] CreateTable()
    {
        uint[] table = new uint[256];
        const uint polynomial = 0x82F63B78;

        for (uint index = 0; index < 256; index++)
        {
            uint crc = index;
            for (int bit = 0; bit < 8; bit++)
                crc = (crc & 1) != 0 ? (crc >> 1) ^ polynomial : crc >> 1;

            table[index] = crc;
        }

        return table;
    }
}

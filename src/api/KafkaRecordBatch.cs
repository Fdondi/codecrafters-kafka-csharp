static class KafkaRecordBatch
{
    public const byte Magic = 2;

    public const int HeaderPrefixSize = 12;
    public const int PartitionLeaderEpochSize = 4;
    public const int MagicSize = 1;
    public const int CrcSize = 4;
    public const int CrcFieldOffset = HeaderPrefixSize + PartitionLeaderEpochSize + MagicSize;
    public const int AttributesOffset = CrcFieldOffset + CrcSize;
    public const int ChecksumPayloadSizeBeforeAttributes = PartitionLeaderEpochSize + MagicSize + CrcSize;

    public static bool TryValidate(byte[] recordBatch) =>
        TryValidate(recordBatch, offset: 0, length: recordBatch.Length);

    public static bool TryValidate(byte[] data, int offset, int length)
    {
        if (length < HeaderPrefixSize)
            return false;

        int batchLength = KafkaBinary.ReadInt32BigEndian(data, offset + 8);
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

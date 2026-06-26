record RequestHeader(
    short RequestApiKey,
    short RequestApiVersion,
    int CorrelationId);

record ApiVersionEntry(short ApiKey, short MinVersion, short MaxVersion)
{
    public void Encode(List<byte> destination, short responseVersion)
    {
        KafkaBinary.WriteInt16BigEndian(destination, ApiKey);
        KafkaBinary.WriteInt16BigEndian(destination, MinVersion);
        KafkaBinary.WriteInt16BigEndian(destination, MaxVersion);
        if (responseVersion >= 3)
            KafkaBinary.WriteTagBuffer(destination);
    }
}

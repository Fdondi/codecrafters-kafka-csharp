static class KafkaStorePaths
{
    public const string LogDirectory = "/tmp/kraft-combined-logs";

    public static string ClusterMetadataLog =>
        $"{LogDirectory}/__cluster_metadata-0/00000000000000000000.log";

    public static string PartitionLog(string topicName, int partitionIndex) =>
        $"{LogDirectory}/{topicName}-{partitionIndex}/00000000000000000000.log";

    public static string PartitionCheckpoint(string topicName, int partitionIndex) =>
        $"{LogDirectory}/{topicName}-{partitionIndex}/partition.checkpoint";
}

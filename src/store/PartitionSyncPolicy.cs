static class PartitionSyncPolicy
{
    public static void MarkDirty(PartitionLogState state, string logPath, string checkpointPath)
    {
        if (!state.Dirty)
            state.FirstDirtyUtc = DateTime.UtcNow;

        state.Dirty = true;
        state.LogPath = logPath;
        state.CheckpointPath = checkpointPath;
    }

    public static bool ShouldSync(PartitionLogState state, DateTime now)
    {
        if (!state.Dirty)
            return false;

        double dirtyForMs = (now - state.FirstDirtyUtc).TotalMilliseconds;
        if (dirtyForMs >= BrokerConfig.FsyncMaxIntervalMs)
            return true;

        if (state.LastFsyncUtc == default)
            return dirtyForMs >= BrokerConfig.FsyncMinIntervalMs;

        double sinceLastFsyncMs = (now - state.LastFsyncUtc).TotalMilliseconds;
        return sinceLastFsyncMs >= BrokerConfig.FsyncMinIntervalMs;
    }

    public static void Sync(PartitionLogState state)
    {
        if (!state.Dirty)
            return;

        using (FileStream stream = new(state.LogPath, FileMode.Open, FileAccess.ReadWrite, FileShare.Read))
            stream.Flush(flushToDisk: true);

        PartitionLogCheckpoint.Save(state.CheckpointPath, state, flushToDisk: true);

        state.Dirty = false;
        state.LastFsyncUtc = DateTime.UtcNow;
    }
}

sealed class PartitionSyncFlusher
{
    private readonly PartitionLogStore _store;
    private readonly Thread _thread;
    private volatile bool _running = true;

    public PartitionSyncFlusher(PartitionLogStore store)
    {
        _store = store;
        _thread = new Thread(FlushLoop)
        {
            IsBackground = true,
            Name = "partition-sync-flusher",
        };
    }

    public void Start() => _thread.Start();

    public void Stop()
    {
        _running = false;
        _thread.Join();
    }

    void FlushLoop()
    {
        int pollIntervalMs = Math.Max(1, BrokerConfig.FsyncMinIntervalMs / 2);

        while (_running)
        {
            Thread.Sleep(pollIntervalMs);
            _store.FlushDirtyPartitions();
        }
    }
}

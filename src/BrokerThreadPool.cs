using System.Collections.Concurrent;
using System.Net.Sockets;

sealed class BrokerThreadPool : IDisposable
{
    private readonly BlockingCollection<Socket> _clients;
    private readonly Thread[] _workers;

    public BrokerThreadPool(int workerCount, Action<Socket> handler)
    {
        if (workerCount <= 0)
            throw new ArgumentOutOfRangeException(nameof(workerCount), workerCount, "Worker count must be positive.");

        _clients = new BlockingCollection<Socket>(boundedCapacity: workerCount);
        _workers = new Thread[workerCount];

        for (int index = 0; index < workerCount; index++)
        {
            int workerIndex = index;
            _workers[index] = new Thread(() => WorkerLoop(handler, _clients))
            {
                IsBackground = true,
                Name = $"broker-worker-{workerIndex}",
            };
            _workers[index].Start();
        }
    }

    public void Enqueue(Socket client) => _clients.Add(client);

    public void Dispose()
    {
        _clients.CompleteAdding();
        foreach (Thread worker in _workers)
            worker.Join();
        _clients.Dispose();
    }

    static void WorkerLoop(Action<Socket> handler, BlockingCollection<Socket> clients)
    {
        foreach (Socket client in clients.GetConsumingEnumerable())
            handler(client);
    }
}

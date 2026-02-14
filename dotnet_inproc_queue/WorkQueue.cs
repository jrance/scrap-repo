using System.Threading.Channels;

public interface IWorkQueue
{
    ValueTask EnqueueAsync(WorkItem item, CancellationToken ct);
    ChannelReader<WorkItem> Reader { get; }
}

public sealed class InMemoryWorkQueue : IWorkQueue
{
    private readonly Channel<WorkItem> _channel;

    public InMemoryWorkQueue(int capacity = 10_000)
    {
        // Bounded prevents unbounded RAM growth under load.
        _channel = Channel.CreateBounded<WorkItem>(new BoundedChannelOptions(capacity)
        {
            SingleReader = false,   // we might scale workers later
            SingleWriter = false,   // many HTTP requests enqueue
            FullMode = BoundedChannelFullMode.Wait // backpressure
        });
    }

    public ChannelReader<WorkItem> Reader => _channel.Reader;

    public ValueTask EnqueueAsync(WorkItem item, CancellationToken ct)
        => _channel.Writer.WriteAsync(item, ct);
}

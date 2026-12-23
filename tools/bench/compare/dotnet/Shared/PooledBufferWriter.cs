using System.Buffers;

namespace FrameworkComparison;

/// <summary>
/// Collects the replies of one read. The array is rented on the first write and returned on
/// disposal, so connections that wait for data hold no reply buffer.
/// </summary>
internal sealed class PooledBufferWriter : IBufferWriter<byte>, IDisposable
{
    private const int InitialSize = 4096;

    /// <summary>The rented array. Only the first <see cref="WrittenCount"/> bytes are valid.</summary>
    public byte[] Buffer { get; private set; } = [];

    public int WrittenCount { get; private set; }

    public ReadOnlyMemory<byte> WrittenMemory => Buffer.AsMemory(0, WrittenCount);

    public void Advance(int count) => WrittenCount += count;

    public Memory<byte> GetMemory(int sizeHint = 0)
    {
        EnsureFree(sizeHint);
        return Buffer.AsMemory(WrittenCount);
    }

    public Span<byte> GetSpan(int sizeHint = 0) => GetMemory(sizeHint).Span;

    public void Dispose()
    {
        ReturnBuffer();
        Buffer = [];
        WrittenCount = 0;
    }

    private void EnsureFree(int sizeHint)
    {
        var needed = WrittenCount + Math.Max(sizeHint, 1);
        if (needed <= Buffer.Length)
        {
            return;
        }

        var size = Math.Max(needed, Math.Max(Buffer.Length * 2, InitialSize));
        var larger = ArrayPool<byte>.Shared.Rent(size);
        WrittenMemory.CopyTo(larger);
        ReturnBuffer();
        Buffer = larger;
    }

    private void ReturnBuffer()
    {
        if (Buffer.Length > 0)
        {
            ArrayPool<byte>.Shared.Return(Buffer);
        }
    }
}

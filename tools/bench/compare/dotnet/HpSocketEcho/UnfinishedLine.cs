namespace FrameworkComparison;

/// <summary>
/// The start of a line whose end has not arrived yet. HP-Socket reads into a buffer of the worker
/// thread, so the connection has to keep these bytes itself. It allocates only when a line is split.
/// </summary>
internal sealed class UnfinishedLine
{
    private byte[] _bytes = [];
    private int _length;

    /// <summary>Returns the kept bytes followed by <paramref name="data"/>.</summary>
    public ReadOnlySpan<byte> Continue(byte[] data)
    {
        if (_length == 0)
        {
            return data;
        }

        var length = _length + data.Length;
        if (length > _bytes.Length)
        {
            Array.Resize(ref _bytes, Math.Max(length, _bytes.Length * 2));
        }

        data.CopyTo(_bytes, _length);
        return _bytes.AsSpan(0, length);
    }

    /// <summary>Keeps what is left after the complete lines. It may be a part of what <see cref="Continue"/> returned.</summary>
    public void Keep(ReadOnlySpan<byte> rest)
    {
        if (rest.Length > _bytes.Length)
        {
            _bytes = new byte[rest.Length];
        }

        rest.CopyTo(_bytes);
        _length = rest.Length;
    }
}

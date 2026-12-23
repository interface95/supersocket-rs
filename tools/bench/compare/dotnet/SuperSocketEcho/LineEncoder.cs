using System.Buffers;
using SuperSocket.ProtoBase;

namespace FrameworkComparison;

/// <summary>Writes a reply line straight into the session's send pipe.</summary>
internal sealed class LineEncoder : IPackageEncoder<string>
{
    public int Encode(IBufferWriter<byte> writer, string pack) => EchoApplication.WriteLine(writer, pack);
}

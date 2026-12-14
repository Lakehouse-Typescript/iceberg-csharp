using Iceberg.IO;

namespace Iceberg.Tests;

internal static class Fixtures
{
    public static string Root => Path.Combine(AppContext.BaseDirectory, "Fixtures");

    public static string Spec(string name) => Path.Combine(Root, "spec", name);

    public static string PyIceberg => Path.Combine(Root, "pyiceberg");
}

/// <summary>
/// Serves files whose recorded locations point at the machine where fixtures were generated,
/// by rewriting the recorded warehouse prefix to the fixtures directory.
/// </summary>
internal sealed class PrefixRewritingFileIO(string fromPrefix, string toPrefix) : IFileIO
{
    public string Rewrite(string location) =>
        location.StartsWith(fromPrefix, StringComparison.Ordinal) ? toPrefix + location[fromPrefix.Length..] : location;

    public Stream OpenRead(string location) => LocalFileIO.Instance.OpenRead(Rewrite(location));
    public bool Exists(string location) => LocalFileIO.Instance.Exists(Rewrite(location));
    public IEnumerable<string> List(string directoryLocation) => LocalFileIO.Instance.List(Rewrite(directoryLocation));
    public Stream Create(string location, bool overwrite = false) => LocalFileIO.Instance.Create(Rewrite(location), overwrite);
    public long GetLength(string location) => LocalFileIO.Instance.GetLength(Rewrite(location));
    public void Delete(string location) => LocalFileIO.Instance.Delete(Rewrite(location));
    public bool RenameIfAbsent(string source, string target) => LocalFileIO.Instance.RenameIfAbsent(Rewrite(source), Rewrite(target));
}

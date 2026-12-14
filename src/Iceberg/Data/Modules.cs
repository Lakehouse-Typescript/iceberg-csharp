using System.Reflection;

namespace Iceberg.Data;

/// <summary>
/// Discovers the optional modules (Iceberg.Parquet, Iceberg.Orc, Iceberg.Puffin) when they are deployed next to
/// the core library, by calling their registration entry points on first use.
/// </summary>
public static class Modules
{
    private static readonly (string Assembly, string Type, string Method)[] Known =
    [
        ("Iceberg.Puffin", "Iceberg.Puffin.PuffinModule", "Register"),
        ("Iceberg.Parquet", "Iceberg.Parquet.ParquetFormat", "Register"),
        ("Iceberg.Orc", "Iceberg.Orc.OrcFormat", "Register"),
    ];

    private static readonly Lazy<IReadOnlyList<string>> Loaded = new(LoadAll);

    /// <summary>Registers every optional module that can be found; returns the names of those loaded.</summary>
    public static IReadOnlyList<string> EnsureLoaded() => Loaded.Value;

    private static IReadOnlyList<string> LoadAll()
    {
        var loaded = new List<string>();
        foreach (var (assembly, type, method) in Known)
        {
            try
            {
                // By name when the app references the module; else from the app directory (not in deps.json).
                var file = Path.Combine(AppContext.BaseDirectory, assembly + ".dll");
                Assembly asm;
                try
                {
                    asm = Assembly.Load(new AssemblyName(assembly));
                }
                catch (FileNotFoundException) when (File.Exists(file))
                {
                    asm = Assembly.LoadFrom(file);
                }

                asm.GetType(type)?.GetMethod(method, BindingFlags.Public | BindingFlags.Static, Type.EmptyTypes)?.Invoke(null, null);
                loaded.Add(assembly);
            }
            catch (Exception e) when (e is FileNotFoundException or FileLoadException or BadImageFormatException or TargetInvocationException)
            {
                // Module not deployed: features that need it report a clear error when used.
            }
        }

        return loaded;
    }
}

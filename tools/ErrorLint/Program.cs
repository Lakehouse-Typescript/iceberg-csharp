using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;

var root = Path.GetFullPath(args.Length == 0 ? "." : args[0]);
var declarations = Directory.EnumerateFiles(Path.Combine(root, "src"), "*.cs", SearchOption.AllDirectories)
    .Where(path => !path.Split(Path.DirectorySeparatorChar).Any(part => part is "bin" or "obj"))
    .SelectMany(path => CSharpSyntaxTree.ParseText(File.ReadAllText(path), path: path)
        .GetRoot().DescendantNodes().OfType<ClassDeclarationSyntax>())
    .Where(declaration => declaration.Modifiers.Any(SyntaxKind.PublicKeyword))
    .ToArray();

var exceptionNames = new HashSet<string>(StringComparer.Ordinal) { "Exception" };
bool changed;
do
{
    changed = false;
    foreach (var declaration in declarations)
    {
        var baseName = declaration.BaseList?.Types.FirstOrDefault()?.Type.ToString().Split('.').Last();
        if (baseName is not null &&
            (exceptionNames.Contains(baseName) || baseName.EndsWith("Exception", StringComparison.Ordinal)))
        {
            changed |= exceptionNames.Add(declaration.Identifier.ValueText);
        }
    }
}
while (changed);

var failures = 0;
foreach (var declaration in declarations)
{
    if (!exceptionNames.Contains(declaration.Identifier.ValueText))
    {
        continue;
    }

    var location = declaration.GetLocation().GetLineSpan();
    if (Path.GetFileName(location.Path) == "Exceptions.cs")
    {
        continue;
    }

    Console.Error.WriteLine($"{Path.GetRelativePath(root, location.Path)}:{location.StartLinePosition.Line + 1} " +
        $"{declaration.Identifier.ValueText} belongs in Exceptions.cs");
    failures++;
}

return failures == 0 ? 0 : 1;

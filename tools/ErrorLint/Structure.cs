using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;

internal static class Structure
{
    public static void Check(string root, SyntaxNode[] sources)
    {
        foreach (var folder in sources.GroupBy(node => Path.GetDirectoryName(node.SyntaxTree.FilePath)!))
        {
            CheckLimit(Path.GetRelativePath(root, folder.Key), "files", folder.Count(), 25);
        }

        foreach (var source in sources)
        {
            var file = Path.GetRelativePath(root, source.SyntaxTree.FilePath);
            CheckLimit(file, "code lines", CodeLines(source), 500);
            foreach (var method in source.DescendantNodes().Where(IsFunction))
            {
                var line = method.GetLocation().GetLineSpan().StartLinePosition.Line + 1;
                var location = $"{file}:{line}";
                CheckLimit(location, "code lines in function", CodeLines(method), 120);
                var body = method.DescendantNodes(node => node == method || !IsFunction(node)).ToArray();
                CheckLimit(location, "complexity", 1 + body.Count(IsBranch), 25);
                var depth = body.Where(IsControl).Select(node => 1 + node.Ancestors()
                    .TakeWhile(parent => parent != method).Count(IsControl)).DefaultIfEmpty().Max();
                CheckLimit(location, "nesting depth", depth, 4);
            }
        }
    }

    private static bool IsFunction(SyntaxNode node) => node is BaseMethodDeclarationSyntax
        or LocalFunctionStatementSyntax or AccessorDeclarationSyntax or AnonymousFunctionExpressionSyntax;

    private static bool IsControl(SyntaxNode node) => node is ForStatementSyntax or CommonForEachStatementSyntax
        or WhileStatementSyntax or DoStatementSyntax or SwitchStatementSyntax or TryStatementSyntax
        || node is IfStatementSyntax { Parent: not ElseClauseSyntax };

    private static bool IsBranch(SyntaxNode node) => node is IfStatementSyntax or ForStatementSyntax
        or CommonForEachStatementSyntax or WhileStatementSyntax or DoStatementSyntax or CatchClauseSyntax
        or ConditionalExpressionSyntax or CaseSwitchLabelSyntax or CasePatternSwitchLabelSyntax
        or SwitchExpressionArmSyntax || node.IsKind(SyntaxKind.LogicalAndExpression)
        || node.IsKind(SyntaxKind.LogicalOrExpression) || node.IsKind(SyntaxKind.CoalesceExpression);

    private static int CodeLines(SyntaxNode node)
    {
        var lines = new HashSet<int>();
        foreach (var token in node.DescendantTokens())
        {
            if (token.IsMissing || token.IsKind(SyntaxKind.EndOfFileToken))
            {
                continue;
            }
            var span = token.GetLocation().GetLineSpan();
            for (var line = span.StartLinePosition.Line; line <= span.EndLinePosition.Line; line++)
            {
                lines.Add(line);
            }
        }
        return lines.Count;
    }

    private static void CheckLimit(string path, string metric, int value, int max)
    {
        if (value > max)
        {
            Console.Error.WriteLine($"{path}: warning: {metric} = {value} (maximum {max})");
        }
    }
}

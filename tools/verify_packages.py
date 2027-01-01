"""Install freshly packed libraries and the CLI, then verify a local table round trip."""

import argparse
import os
import shutil
import subprocess
import tempfile
from pathlib import Path
from xml.etree import ElementTree
from zipfile import ZipFile


LIBRARIES = ("Iceberg", "Iceberg.Parquet", "Iceberg.Orc", "Iceberg.Puffin", "Iceberg.S3")
TOOL = "iceberg-cs"
PACKAGE_DOCUMENTS = {
    "README.md",
    "LICENSE",
    "FEATURES.md",
    "GUIDE.md",
    "third-party/NOTICE.md",
    "third-party/Apache.DataSketches.LICENSE",
    "third-party/Apache.DataSketches.NOTICE",
    "third-party/K4os.Compression.LZ4.LICENSE",
    "third-party/LZ4.LICENSE",
    "third-party/ZstdSharp.LICENSE",
    "third-party/Zstandard.LICENSE",
}

PROGRAM = """
using Iceberg;
using Iceberg.Catalog;
using Iceberg.Data;
using Iceberg.IO;
using Iceberg.Types;

_ = typeof(S3FileIO);
var schema = new Schema(
    NestedField.Required(1, "id", IcebergTypes.Long),
    NestedField.Required(2, "category", IcebergTypes.String));
var table = Table.Create(args[0], schema, properties: new Dictionary<string, string>
{
    ["format-version"] = "3",
    [MetadataFiles.CompressionProperty] = "gzip",
});
var append = table.NewAppend();
foreach (var (format, id, category) in new[] { ("parquet", 17L, "001"), ("orc", 18L, "1") })
{
    using var writer = new TableWriter(table, format);
    writer.Write(new Record(table.Schema, id, category));
    foreach (var file in writer.Complete()) append.AppendFile(file);
}
append.Commit();

var target = table.NewScan().PlanFiles().Single(task => task.File.FileFormat == "ORC").File.FilePath;
table.NewRowDelta().DeletePositions(table, new Dictionary<string, IEnumerable<long>> { [target] = [0] }).Commit();
var row = table.ReadRows(columns: ["id", "category", "_row_id"]).Single();
if ((long)row[0]! != 17L || !Equals(row[1], "001") || row[2] is not long)
{
    throw new InvalidOperationException("Unexpected row in the package smoke test");
}

File.Copy(table.MetadataLocation, args[1]);
"""


def verify(feed: Path, version: str, dotnet: str) -> None:
    for package in (*LIBRARIES, TOOL):
        with ZipFile(feed / f"{package}.{version}.nupkg") as archive:
            missing = PACKAGE_DOCUMENTS.difference(archive.namelist())
            if missing:
                raise RuntimeError(f"{package} is missing documents: {', '.join(sorted(missing))}")
            manifest = ElementTree.fromstring(archive.read(f"{package}.nuspec"))
            license_node = manifest.find("{*}metadata/{*}license")
            if license_node is None or license_node.get("type") != "expression" or license_node.text != "Apache-2.0":
                raise RuntimeError(f"{package} must declare the Apache-2.0 license expression")

    with tempfile.TemporaryDirectory(prefix="iceberg-packages-") as temporary:
        project = Path(temporary)
        config = project / "NuGet.Config"
        write_sources(config, feed)
        environment = dict(os.environ, NUGET_PACKAGES=str(project / "nuget"))
        dotnet_path = Path(shutil.which(dotnet) or dotnet).resolve()
        environment["DOTNET_ROOT"] = str(dotnet_path.parent)

        def run(*args, **kwargs):
            return subprocess.run(
                [str(dotnet_path), *args], cwd=project, env=environment, check=True,
                encoding="utf-8", **kwargs,
            )

        write_project(project / "Consumer.csproj", version)
        (project / "Program.cs").write_text(PROGRAM, encoding="utf-8")
        run("restore", "Consumer.csproj", "--configfile", str(config))
        table = project / "table"
        metadata = project / "legacy.metadata.json.gz"
        run("run", "--project", "Consumer.csproj", "-c", "Release", "--no-restore", "--", str(table), str(metadata))

        tools = project / "tools"
        run("tool", "install", TOOL, "--version", version, "--tool-path", str(tools), "--configfile", str(config))
        cli = tools / (TOOL + (".exe" if os.name == "nt" else ""))
        output = subprocess.run(
            [str(cli), "read", str(metadata), "--columns", "id,category", "--where", "category='001'"],
            cwd=project, env=environment, check=True, capture_output=True, encoding="utf-8",
        ).stdout
        if output.splitlines() != ["id | category", "17 | 001", "(1 row(s))"]:
            raise RuntimeError(f"Unexpected output from the installed CLI:\n{output}")

        invalid = subprocess.run(
            [str(cli), "read", str(table), "--limit", "2147483648"],
            cwd=project, env=environment, capture_output=True, encoding="utf-8",
        )
        if invalid.returncode != 2 or "--limit requires a non-negative integer" not in invalid.stderr:
            raise RuntimeError(f"The installed CLI did not report an invalid limit:\n{invalid.stderr}")

    print("Verified all five library packages and the installed CLI against a v3 Iceberg table.")


def write_sources(path: Path, feed: Path) -> None:
    config = ElementTree.Element("configuration")
    sources = ElementTree.SubElement(config, "packageSources")
    ElementTree.SubElement(sources, "clear")
    ElementTree.SubElement(sources, "add", key="local", value=str(feed))
    ElementTree.SubElement(sources, "add", key="public", value="https://api.nuget.org/v3/index.json")
    mapping = ElementTree.SubElement(config, "packageSourceMapping")
    local = ElementTree.SubElement(mapping, "packageSource", key="local")
    for package in (*LIBRARIES, TOOL):
        ElementTree.SubElement(local, "package", pattern=package)
    public = ElementTree.SubElement(mapping, "packageSource", key="public")
    ElementTree.SubElement(public, "package", pattern="*")
    ElementTree.ElementTree(config).write(path, encoding="utf-8", xml_declaration=True)


def write_project(path: Path, version: str) -> None:
    project = ElementTree.Element("Project", Sdk="Microsoft.NET.Sdk")
    properties = ElementTree.SubElement(project, "PropertyGroup")
    ElementTree.SubElement(properties, "OutputType").text = "Exe"
    ElementTree.SubElement(properties, "TargetFramework").text = "net10.0"
    ElementTree.SubElement(properties, "ImplicitUsings").text = "enable"
    packages = ElementTree.SubElement(project, "ItemGroup")
    for package in LIBRARIES:
        ElementTree.SubElement(packages, "PackageReference", Include=package, Version=f"[{version}]")
    ElementTree.ElementTree(project).write(path, encoding="utf-8")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("feed", type=Path)
    parser.add_argument("version")
    parser.add_argument("--dotnet", default="dotnet", help="Path to the .NET SDK executable")
    args = parser.parse_args()
    verify(args.feed.resolve(), args.version, args.dotnet)

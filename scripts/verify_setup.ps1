$ErrorActionPreference = "Stop"

$projectRoot = Split-Path -Parent $PSScriptRoot
$javaHome = Get-ChildItem -LiteralPath "C:\Program Files\Eclipse Adoptium" -Directory -ErrorAction SilentlyContinue |
    Where-Object { $_.Name -like "jdk-17*-hotspot" } |
    Sort-Object Name -Descending |
    Select-Object -First 1 -ExpandProperty FullName

if (-not $javaHome -or -not (Test-Path -LiteralPath $javaHome)) {
    throw "Java 17 was not found. Install Eclipse Temurin JDK 17 first."
}

$env:JAVA_HOME = $javaHome
$env:Path = "$javaHome\bin;$env:Path"
$env:PYTHONUTF8 = "1"
$env:PYTHONIOENCODING = "utf-8"
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8

Set-Location -LiteralPath $projectRoot

$javaTemp = Join-Path $projectRoot ".java-tmp"
New-Item -ItemType Directory -Path $javaTemp -Force | Out-Null
$env:TEMP = $javaTemp
$env:TMP = $javaTemp
if ($env:JAVA_TOOL_OPTIONS -notmatch "jdk\.net\.unixdomain\.tmpdir") {
    $env:JAVA_TOOL_OPTIONS = ("{0} -Djdk.net.unixdomain.tmpdir={1}" -f $env:JAVA_TOOL_OPTIONS, $javaTemp).Trim()
}

$hadoopHome = Join-Path $projectRoot "tools\hadoop-3.5.0"
if (-not (Test-Path -LiteralPath (Join-Path $hadoopHome "bin\winutils.exe"))) {
    throw "Hadoop 3.5.0 Windows native tools were not found. Run scripts/setup_windows.ps1 first."
}

$env:HADOOP_HOME = $hadoopHome
$env:Path = "$hadoopHome\bin;$env:Path"

Write-Host "Java:"
& "$javaHome\bin\java.exe" -version

Write-Host "Python:"
& ".\.venv\Scripts\python.exe" --version

Write-Host "PySpark:"
& ".\.venv\Scripts\python.exe" -c "import pyspark; print(pyspark.__version__)"

Write-Host "Docker Compose:"
docker compose version

Write-Host "Hadoop Windows native:"
& "$hadoopHome\bin\winutils.exe" systeminfo | Select-Object -First 1

Write-Host "Spark smoke test:"
& ".\.venv\Scripts\python.exe" -m src.main

Write-Host "Parquet write/read test:"
& ".\.venv\Scripts\python.exe" -c "from src.common.spark_session import create_spark_session; s=create_spark_session(); p='output/bronze/setup_smoke'; s.createDataFrame([(1, 'OK')], ['id', 'status']).write.mode('overwrite').parquet(p); print('PARQUET_ROWS=', s.read.parquet(p).count()); s.stop()"


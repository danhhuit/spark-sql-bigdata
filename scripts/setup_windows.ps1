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
    & (Join-Path $PSScriptRoot "setup_hadoop_windows.ps1")
}

$env:HADOOP_HOME = $hadoopHome
$env:Path = "$hadoopHome\bin;$env:Path"

[Environment]::SetEnvironmentVariable("JAVA_HOME", $javaHome, "User")
[Environment]::SetEnvironmentVariable("HADOOP_HOME", $hadoopHome, "User")

if (-not (Test-Path -LiteralPath ".venv\Scripts\python.exe")) {
    py -3.11 -m venv .venv
}

& ".\.venv\Scripts\python.exe" -m pip install --upgrade pip
& ".\.venv\Scripts\python.exe" -m pip install -r requirements.txt
& ".\.venv\Scripts\python.exe" -m pip freeze | Set-Content -Encoding UTF8 requirements-lock.txt

Write-Host "Setup completed. Activate with: .\.venv\Scripts\Activate.ps1"


$ErrorActionPreference = "Stop"

$projectRoot = Split-Path -Parent $PSScriptRoot
$toolsDir = Join-Path $projectRoot "tools"
$hadoopHome = Join-Path $toolsDir "hadoop-3.5.0"
$archivePath = Join-Path $toolsDir "hadoop-3.5.0.zip"
$downloadUrl = "https://github.com/zehelh/winutils/releases/download/hadoop-3.5.0/hadoop-3.5.0.zip"
$expectedSha256 = "8b1bbfd09568aa3a52449671486a131e06162433444f84f38c3ded221484a741"

if (Test-Path -LiteralPath (Join-Path $hadoopHome "bin\winutils.exe")) {
    Write-Host "Hadoop 3.5.0 Windows native tools are already installed."
    exit 0
}

New-Item -ItemType Directory -Path $toolsDir -Force | Out-Null
Invoke-WebRequest -Uri $downloadUrl -OutFile $archivePath

$actualSha256 = (Get-FileHash -LiteralPath $archivePath -Algorithm SHA256).Hash.ToLowerInvariant()
if ($actualSha256 -ne $expectedSha256) {
    throw "Hadoop Windows archive checksum mismatch. Expected $expectedSha256 but got $actualSha256."
}

Expand-Archive -LiteralPath $archivePath -DestinationPath $toolsDir -Force

if (-not (Test-Path -LiteralPath (Join-Path $hadoopHome "bin\winutils.exe"))) {
    throw "winutils.exe was not found after extracting the verified archive."
}

Write-Host "Hadoop 3.5.0 Windows native tools installed at $hadoopHome"


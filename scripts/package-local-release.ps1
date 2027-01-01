[CmdletBinding()]
param(
    [string]$Target,
    [string]$OutDir,
    [string]$BinDir,
    [ValidateSet('release', 'dev')][string]$Profile = 'release'
)

$ErrorActionPreference = 'Stop'
$arguments = @((Join-Path $PSScriptRoot 'package_local_release.py'), '--profile', $Profile)
if ($Target) { $arguments += @('--target', $Target) }
if ($OutDir) { $arguments += @('--out-dir', $OutDir) }
if ($BinDir) { $arguments += @('--bin-dir', $BinDir) }
$python = if ($env:OS -eq 'Windows_NT') { 'python' } else { 'python3' }
& $python @arguments
if ($LASTEXITCODE -ne 0) { throw "Packaging failed ($LASTEXITCODE)" }

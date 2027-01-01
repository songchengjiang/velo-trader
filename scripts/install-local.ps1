[CmdletBinding(PositionalBinding=$false)]
param(
    [string]$Prefix = $env:VELO_INSTALL_DIR,
    [Alias('no-modify-path')][switch]$NoModifyPath,
    [Parameter(ValueFromRemainingArguments=$true)][string[]]$Remaining
)

$ErrorActionPreference = 'Stop'
# Direct PowerShell calls treat GNU-style double dashes as positional strings.
for ($i = 0; $i -lt $Remaining.Count; $i++) {
    switch ($Remaining[$i]) {
        '--no-modify-path' { $NoModifyPath = $true }
        '--prefix' {
            $i++
            if (!$Remaining[$i] -or $Remaining[$i].StartsWith('--')) { throw 'Missing prefix' }
            $Prefix = $Remaining[$i]
        }
        default { throw "Unknown option $($Remaining[$i])" }
    }
}
if (!$Prefix) { $Prefix = Join-Path $env:USERPROFILE '.velo' }
$licenses = @('LICENSE-APACHE', 'LICENSE-LGPL-3.0', 'LICENSE-MIT', 'NOTICE', 'THIRD_PARTY_LICENSES.md')
$binaries = @('bin/velo.exe', 'bin/velot.exe')
$files = $licenses + $binaries + @('install.ps1', 'install.sh')
$manifest = Join-Path $PSScriptRoot 'SHA256SUMS'
if ((Test-Path -LiteralPath "$PSScriptRoot/bin/velod.exe") -or
    (Test-Path -LiteralPath "$PSScriptRoot/bin/velod")) {
    throw 'Unexpected server binary'
}
foreach ($name in ($files + @('bin', 'SHA256SUMS'))) {
    $item = Get-Item -LiteralPath (Join-Path $PSScriptRoot $name)
    if ($item.Attributes -band [IO.FileAttributes]::ReparsePoint) {
        throw "Unexpected link in package ($name)"
    }
}
# Check every required path before creating any installation directories.
$lines = @(Get-Content -LiteralPath $manifest -Encoding ASCII)
if ($lines.Count -ne $files.Count) { throw 'Invalid SHA256SUMS length' }
foreach ($name in $files) {
    $file = Join-Path $PSScriptRoot $name
    $hash = (Get-FileHash -Algorithm SHA256 -LiteralPath $file).Hash.ToLowerInvariant()
    if ($lines -cnotcontains "$hash  $name") { throw "Checksum mismatch ($name)" }
}

$bin = Join-Path $Prefix 'bin'
$docs = Join-Path $Prefix 'share/velo/licenses'
New-Item -ItemType Directory -Path $bin, $docs -Force | Out-Null
foreach ($file in $binaries) {
    Copy-Item -LiteralPath (Join-Path $PSScriptRoot $file) -Destination $bin -Force
}
foreach ($file in $licenses) {
    Copy-Item -LiteralPath (Join-Path $PSScriptRoot $file) -Destination $docs -Force
}
& (Join-Path $bin 'velo.exe') --version
if ($LASTEXITCODE -ne 0) { throw 'velo self-check failed' }
& (Join-Path $bin 'velot.exe') --build-info
if ($LASTEXITCODE -ne 0) { throw 'velot self-check failed' }
Write-Host "Installed velo and velot in $bin"
if (!$NoModifyPath -and ($env:PATH -split ';') -notcontains $bin) {
    Write-Host "Add $bin to your user PATH to use the tools from any directory."
}

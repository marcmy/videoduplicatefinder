# Offline regression checks for verified FFmpeg release fixture provisioning.
$ErrorActionPreference = 'Stop'
# Expected mock failures are asserted below, not warnings from the real installer.
$WarningPreference = 'SilentlyContinue'
. (Join-Path $PSScriptRoot 'install-perf-ffmpeg.ps1')

function Assert-Equal($actual, $expected, [string]$message) {
    if ($actual -cne $expected) { throw "$message (expected: $expected; actual: $actual)" }
}
function Assert-Fails([scriptblock]$action, [string]$messagePattern) {
    try { & $action | Out-Null } catch {
        if ($_.Exception.Message -match $messagePattern) { return }
        throw
    }
    throw "Expected failure matching '$messagePattern'."
}

$digest = 'a' * 64
$other = 'b' * 64
$manifest = @(
    "$digest  ffmpeg-n8.1-latest-win64-gpl-shared-8.1.zip",
    "$digest *ffmpeg-n9.1-latest-win64-gpl-shared-9.1.zip",
    "$other  ffmpeg-n9.10-latest-win64-gpl-shared-9.10.zip",
    "$digest  ffmpeg-n9.1-latest-linux64-gpl-shared-9.1.tar.xz",
    "$other  ffmpeg-n8.1-latest-linux64-gpl-shared-8.1.tar.xz",
    "$digest  ffmpeg-master-latest-win64-gpl-shared.zip",
    "$digest  ffmpeg-n9.99-latest-win64-gpl-9.99.zip",
    "$digest  ffmpeg-n9.99-latest-win64-lgpl-shared-9.99.zip",
    "$digest  ffmpeg-n9.99-latest-winarm64-gpl-shared-9.99.zip",
    "$digest  ffmpeg-n9.99-latest-win64-gpl-shared-9.98.zip",
    "$digest  ../ffmpeg-n9.99-latest-win64-gpl-shared-9.99.zip",
    ''
)
$win9 = Select-PerfFfmpegManifestAsset -BindingMajor 9 -Platform win64 -ChecksumLines $manifest
Assert-Equal $win9.Name 'ffmpeg-n9.10-latest-win64-gpl-shared-9.10.zip' 'Select newest numeric Windows 9 release'
Assert-Equal $win9.Sha256 $other 'Read selected archive hash'
Assert-Equal (Select-PerfFfmpegManifestAsset -BindingMajor 8 -Platform win64 -ChecksumLines $manifest).Name 'ffmpeg-n8.1-latest-win64-gpl-shared-8.1.zip' 'Select Windows 8'
Assert-Equal (Select-PerfFfmpegManifestAsset -BindingMajor 9 -Platform linux64 -ChecksumLines $manifest).Name 'ffmpeg-n9.1-latest-linux64-gpl-shared-9.1.tar.xz' 'Select Linux 9'
Assert-Equal (Select-PerfFfmpegManifestAsset -BindingMajor 8 -Platform linux64 -ChecksumLines $manifest).Name 'ffmpeg-n8.1-latest-linux64-gpl-shared-8.1.tar.xz' 'Select Linux 8'
Assert-Fails { Select-PerfFfmpegManifestAsset -BindingMajor 9 -Platform win64 -ChecksumLines ($manifest + "$digest  ffmpeg-n9.10-latest-win64-gpl-shared-9.10.zip") } 'exactly one SHA-256'
Assert-Fails { Select-PerfFfmpegManifestAsset -BindingMajor 9 -Platform win64 -ChecksumLines @('not-a-hash ffmpeg-n9.1-latest-win64-gpl-shared-9.1.zip') } 'Invalid FFmpeg checksum manifest entry'
Assert-Fails { Select-PerfFfmpegManifestAsset -BindingMajor 9 -Platform win64 -ChecksumLines @() } 'manifest is empty'
Assert-Fails { Select-PerfFfmpegManifestAsset -BindingMajor 9 -Platform linux64 -ChecksumLines @("$digest  ../ffmpeg-n9.1-latest-linux64-gpl-shared-9.1.tar.xz") } 'No shared GPL FFmpeg'
Assert-Fails { Select-PerfFfmpegManifestAsset -BindingMajor 7 -Platform win64 -ChecksumLines $manifest } 'ValidateSet|argument'
Assert-Fails { Select-PerfFfmpegManifestAsset -BindingMajor 9 -Platform winarm64 -ChecksumLines $manifest } 'ValidateSet|argument'

$root = Join-Path ([IO.Path]::GetTempPath()) "vdf-ffmpeg-tests-$([Guid]::NewGuid().ToString('N'))"
New-Item -ItemType Directory -Path $root | Out-Null
try {
    $goodPayload = Join-Path $root 'good'
    $badPayload = Join-Path $root 'bad'
    [IO.File]::WriteAllText($goodPayload, 'verified archive bytes')
    [IO.File]::WriteAllText($badPayload, 'archive changed after manifest')
    $script:goodHash = (Get-FileHash $goodPayload -Algorithm SHA256).Hash.ToLowerInvariant()
    $script:archiveName = 'ffmpeg-n9.1-latest-linux64-gpl-shared-9.1.tar.xz'
    $script:expectedBaseUrl = 'https://github.com/FFmpeg-Builds/FFmpeg-Builds/releases/download/latest'
    $script:manifestCalls = 0
    $script:archiveCalls = 0
    $script:behavior = 'race'

    # Mock only public download and delay; the actual selection, retry, hashing and
    # staging cleanup runs unchanged.
    function Start-Sleep { param([int]$Seconds) }
    function Invoke-PerfFfmpegDownload {
        param([string]$Curl, [string]$Url, [string]$Destination)
        Assert-Equal $Curl 'mock-curl' 'Use only injected downloader'
        if ($Url -ceq "$script:expectedBaseUrl/checksums.sha256") {
            $script:manifestCalls++
            if ($script:behavior -eq 'network' -and $script:manifestCalls -eq 1) { throw 'temporary network failure' }
            [IO.File]::WriteAllText($Destination, "$script:goodHash  $script:archiveName`n")
        } else {
            Assert-Equal $Url "$script:expectedBaseUrl/$script:archiveName" 'Only canonical shared release archive can be downloaded'
            $script:archiveCalls++
            $source = if ($script:behavior -eq 'persistent' -or ($script:behavior -eq 'race' -and $script:archiveCalls -eq 1)) { $badPayload } else { $goodPayload }
            Copy-Item -LiteralPath $source -Destination $Destination
        }
    }
    foreach ($behavior in @('race', 'network', 'persistent')) {
        $script:behavior = $behavior
        $script:manifestCalls = 0
        $script:archiveCalls = 0
        $download = Join-Path $root $behavior
        New-Item -ItemType Directory -Path $download | Out-Null
        if ($behavior -eq 'persistent') {
            Assert-Fails { Get-VerifiedPerfFfmpegArchive -BindingMajor 9 -Platform linux64 -Curl 'mock-curl' -DownloadRoot $download } 'checksum mismatch'
            Assert-Equal $script:manifestCalls 3 'Bound retries after persistent mismatch'
            Assert-Equal $script:archiveCalls 3 'Do not loop indefinitely'
            Assert-Equal @(Get-ChildItem -LiteralPath $download).Count 0 'Unverified downloads are removed'
        } else {
            $result = Get-VerifiedPerfFfmpegArchive -BindingMajor 9 -Platform linux64 -Curl 'mock-curl' -DownloadRoot $download
            Assert-Equal $script:manifestCalls 2 'Re-fetch the manifest after a failed attempt'
            Assert-Equal $script:archiveCalls $(if ($behavior -eq 'race') { 2 } else { 1 }) 'Re-fetch archive only after successful manifest'
            Assert-Equal (Get-FileHash $result.Path -Algorithm SHA256).Hash.ToLowerInvariant() $script:goodHash 'Return only verified archive'
            Assert-Equal @(Get-ChildItem -LiteralPath $download).Count 1 'Only verified attempt remains'
        }
    }
} finally {
    Remove-Item -LiteralPath $root -Recurse -Force
}
Write-Host 'FFmpeg fixture manifest selection and verification tests passed.'

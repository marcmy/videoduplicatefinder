# Verified FFmpeg fixtures for integration tests and paired performance probes.
function Select-PerfFfmpegAsset {
    param(
        [Parameter(Mandatory)] [ValidateSet('8','9')] [string]$BindingMajor,
        [Parameter(Mandatory)] [ValidateSet('win64','linux64')] [string]$Platform,
        [Parameter(Mandatory)] [string[]]$AssetNames
    )
    $extension = if ($Platform -eq 'win64') { 'zip' } else { 'tar.xz' }
    $pattern = '^ffmpeg-n(?<version>' + $BindingMajor + '\.\d+(?:\.\d+)?)-latest-' +
        $Platform + '-gpl-shared-\k<version>\.' + [regex]::Escape($extension) + '$'
    $candidates = foreach ($name in $AssetNames) {
        if ($name -cmatch $pattern) {
            [pscustomobject]@{ Name = $name; Version = [version]$Matches['version'] }
        }
    }
    $selected = $candidates | Sort-Object Version -Descending | Select-Object -First 1
    if (!$selected) { throw "No shared GPL FFmpeg $BindingMajor.x fixture for $Platform in the latest release." }
    return $selected
}

# The checksum manifest already lists the release assets and their hashes. Using
# it directly avoids the shared runner IP's unauthenticated GitHub API quota.
function Select-PerfFfmpegManifestAsset {
    param(
        [Parameter(Mandatory)] [ValidateSet('8','9')] [string]$BindingMajor,
        [Parameter(Mandatory)] [ValidateSet('win64','linux64')] [string]$Platform,
        [Parameter(Mandatory)] [AllowEmptyCollection()] [AllowEmptyString()] [string[]]$ChecksumLines
    )
    $entries = @(foreach ($line in $ChecksumLines) {
        if ([string]::IsNullOrWhiteSpace($line)) { continue }
        if ($line -cnotmatch '^(?<digest>[0-9a-fA-F]{64})\s+\*?(?<name>\S+)\s*$') {
            throw 'Invalid FFmpeg checksum manifest entry.'
        }
        [pscustomobject]@{ Name = $Matches['name']; Sha256 = $Matches['digest'].ToLowerInvariant() }
    })
    if ($entries.Count -eq 0) { throw 'FFmpeg checksum manifest is empty.' }
    $selected = Select-PerfFfmpegAsset -BindingMajor $BindingMajor -Platform $Platform -AssetNames @($entries.Name)
    $checksums = @($entries | Where-Object { $_.Name -ceq $selected.Name })
    if ($checksums.Count -ne 1) { throw "Expected exactly one SHA-256 checksum for $($selected.Name)" }
    return [pscustomobject]@{ Name = $selected.Name; Version = $selected.Version; Sha256 = $checksums[0].Sha256 }
}

function Invoke-PerfFfmpegDownload {
    param([string]$Curl, [string]$Url, [string]$Destination)
    # Only the fixed public release URL and its HTTPS asset redirect are used.
    & $Curl --fail --location --proto '=https' --proto-redir '=https' --connect-timeout 15 --max-time 180 --silent --show-error $Url --output $Destination
    if ($LASTEXITCODE -ne 0) { throw "Failed to download $Url" }
}

function Get-VerifiedPerfFfmpegArchive {
    param(
        [Parameter(Mandatory)] [ValidateSet('8','9')] [string]$BindingMajor,
        [Parameter(Mandatory)] [ValidateSet('win64','linux64')] [string]$Platform,
        [Parameter(Mandatory)] [string]$Curl,
        [Parameter(Mandatory)] [string]$DownloadRoot
    )
    $baseUrl = 'https://github.com/FFmpeg-Builds/FFmpeg-Builds/releases/download/latest'
    # A rolling release can change between manifest and archive downloads.
    # Retry the entire pair, never accept an unverified or mismatched archive.
    for ($attempt = 1; $attempt -le 3; $attempt++) {
        $attemptRoot = Join-Path $DownloadRoot "attempt-$attempt"
        New-Item -ItemType Directory -Path $attemptRoot -ErrorAction Stop | Out-Null
        $verified = $false
        try {
            $checksumPath = Join-Path $attemptRoot 'checksums.sha256'
            Invoke-PerfFfmpegDownload -Curl $Curl -Url "$baseUrl/checksums.sha256" -Destination $checksumPath
            $selected = Select-PerfFfmpegManifestAsset -BindingMajor $BindingMajor -Platform $Platform -ChecksumLines @(Get-Content -LiteralPath $checksumPath -ErrorAction Stop)
            $archivePath = Join-Path $attemptRoot $selected.Name
            Invoke-PerfFfmpegDownload -Curl $Curl -Url "$baseUrl/$($selected.Name)" -Destination $archivePath
            $actual = (Get-FileHash -LiteralPath $archivePath -Algorithm SHA256 -ErrorAction Stop).Hash.ToLowerInvariant()
            if ($actual -cne $selected.Sha256) {
                throw "FFmpeg archive checksum mismatch: expected $($selected.Sha256), got $actual"
            }
            $verified = $true
            return [pscustomobject]@{ Name = $selected.Name; Version = $selected.Version; Path = $archivePath }
        } catch {
            if ($attempt -eq 3) { throw }
            Write-Warning "FFmpeg fixture attempt ${attempt} failed: $($_.Exception.Message) Retrying the manifest and archive."
            Start-Sleep -Seconds 2
        } finally {
            if (!$verified) { Remove-Item -LiteralPath $attemptRoot -Recurse -Force -ErrorAction SilentlyContinue }
        }
    }
}

function Install-PerfFfmpeg {
    param([Parameter(Mandatory)] [ValidateSet('8','9')] [string]$BindingMajor)
    if ([System.Runtime.InteropServices.RuntimeInformation]::OSArchitecture -ne 'X64') {
        throw 'Automatic FFmpeg fixture provisioning requires an x64 runner.'
    }
    if ($IsWindows) {
        $platform = 'win64'
        $exe = 'ffmpeg.exe'
        $probe = 'ffprobe.exe'
        $curl = 'curl.exe'
        $nativeLibraries = if ($BindingMajor -eq '8') {
            @('avcodec-62.dll', 'avformat-62.dll', 'avutil-60.dll', 'swscale-9.dll', 'swresample-6.dll')
        } else {
            @('avcodec-63.dll', 'avformat-63.dll', 'avutil-61.dll', 'swscale-10.dll', 'swresample-7.dll')
        }
    } elseif ($IsLinux) {
        $platform = 'linux64'
        $exe = 'ffmpeg'
        $probe = 'ffprobe'
        $curl = 'curl'
        $nativeLibraries = if ($BindingMajor -eq '8') {
            @('libavcodec.so.62', 'libavformat.so.62', 'libavutil.so.60', 'libswscale.so.9', 'libswresample.so.6')
        } else {
            @('libavcodec.so.63', 'libavformat.so.63', 'libavutil.so.61', 'libswscale.so.10', 'libswresample.so.7')
        }
    } else {
        throw 'Automatic FFmpeg fixture provisioning supports Windows and Linux x64.'
    }

    # Resolve only stable, matching-major, GPL shared artifacts from the same
    # publisher used previously. Never use master, static, or another major.
    $tempRoot = if ($env:RUNNER_TEMP) { $env:RUNNER_TEMP } else { [IO.Path]::GetTempPath() }
    $downloadRoot = Join-Path $tempRoot "vdf-ffmpeg-download-$([Guid]::NewGuid().ToString('N'))"
    New-Item -ItemType Directory -Path $downloadRoot -ErrorAction Stop | Out-Null
    try {
        $verified = Get-VerifiedPerfFfmpegArchive -BindingMajor $BindingMajor -Platform $platform -Curl $curl -DownloadRoot $downloadRoot
        $version = $verified.Version.ToString()
        $zipPath = $verified.Path
        $extractRoot = Join-Path $tempRoot "vdf-ffmpeg-shared-$version"

        if (Test-Path -LiteralPath $extractRoot) { Remove-Item -LiteralPath $extractRoot -Recurse -Force -ErrorAction Stop }
        New-Item -ItemType Directory -Path $extractRoot -Force -ErrorAction Stop | Out-Null
        if ($IsWindows) {
            Expand-Archive -LiteralPath $zipPath -DestinationPath $extractRoot -Force -ErrorAction Stop
        } else {
            & tar -xJf $zipPath -C $extractRoot
            if ($LASTEXITCODE -ne 0) { throw "Failed to extract $($verified.Name)" }
        }
    } finally {
        Remove-Item -LiteralPath $downloadRoot -Recurse -Force -ErrorAction SilentlyContinue
    }
    $ffmpeg = Get-ChildItem -LiteralPath $extractRoot -Filter $exe -File -Recurse | Select-Object -First 1
    $ffprobe = Get-ChildItem -LiteralPath $extractRoot -Filter $probe -File -Recurse | Select-Object -First 1
    if (!$ffmpeg -or !$ffprobe) { throw "Shared archive did not contain $exe and $probe" }
    if ($ffmpeg.DirectoryName -ne $ffprobe.DirectoryName) { throw 'ffmpeg and ffprobe were not co-located' }

    $bin = $ffmpeg.DirectoryName
    $libraryRoot = if ($IsWindows) { $bin } else { Join-Path $bin '../lib' }
    foreach ($library in $nativeLibraries) {
        if (!(Test-Path -LiteralPath (Join-Path $libraryRoot $library) -PathType Leaf)) {
            throw "Shared FFmpeg build is missing required native library: $library"
        }
    }
    # Also verify both executables load their shared libraries successfully.
    & $ffmpeg.FullName -hide_banner -version | Out-Host
    if ($LASTEXITCODE -ne 0) { throw 'Verified ffmpeg executable could not run.' }
    & $ffprobe.FullName -hide_banner -version | Out-Host
    if ($LASTEXITCODE -ne 0) { throw 'Verified ffprobe executable could not run.' }
    Write-Host "Using verified FFmpeg $version from $bin"
    return $bin
}

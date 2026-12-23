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
    $release = Invoke-RestMethod -Uri 'https://api.github.com/repos/FFmpeg-Builds/FFmpeg-Builds/releases/tags/latest' -Headers @{ Accept = 'application/vnd.github+json' } -MaximumRetryCount 3 -RetryIntervalSec 2 -TimeoutSec 30
    if ($release.tag_name -ne 'latest') { throw 'Unexpected FFmpeg release tag.' }
    $selected = Select-PerfFfmpegAsset -BindingMajor $BindingMajor -Platform $platform -AssetNames @($release.assets.name)
    if (@($release.assets | Where-Object name -ceq 'checksums.sha256').Count -ne 1) {
        throw 'Latest FFmpeg release is missing its checksum manifest.'
    }
    $archive = $selected.Name
    $version = $selected.Version.ToString()
    $baseUrl = 'https://github.com/FFmpeg-Builds/FFmpeg-Builds/releases/download/latest'
    $tempRoot = if ($env:RUNNER_TEMP) { $env:RUNNER_TEMP } else { [IO.Path]::GetTempPath() }
    $zipPath = Join-Path $tempRoot $archive
    $extractRoot = Join-Path $tempRoot "vdf-ffmpeg-shared-$version"
    $checksumPath = Join-Path $tempRoot 'ffmpeg-checksums.sha256'

    & $curl --fail --location --retry 3 --retry-delay 2 --silent --show-error "$baseUrl/$archive" --output $zipPath
    if ($LASTEXITCODE -ne 0) { throw "Failed to download $archive" }
    & $curl --fail --location --retry 3 --retry-delay 2 --silent --show-error "$baseUrl/checksums.sha256" --output $checksumPath
    if ($LASTEXITCODE -ne 0) { throw 'Failed to download FFmpeg checksums.sha256' }

    $checksumPattern = '^([0-9a-fA-F]{64})\s+\*?' + [regex]::Escape($archive) + '\s*$'
    $checksumLines = @(Get-Content -LiteralPath $checksumPath | Where-Object { $_ -match $checksumPattern })
    if ($checksumLines.Count -ne 1) { throw "Expected exactly one SHA-256 checksum for $archive" }
    $expected = [regex]::Match($checksumLines[0], $checksumPattern).Groups[1].Value.ToLowerInvariant()
    $actual = (Get-FileHash -LiteralPath $zipPath -Algorithm SHA256).Hash.ToLowerInvariant()
    if ($actual -ne $expected) {
        throw "FFmpeg archive checksum mismatch: expected $expected, got $actual"
    }

    if (Test-Path -LiteralPath $extractRoot) { Remove-Item -LiteralPath $extractRoot -Recurse -Force }
    New-Item -ItemType Directory -Path $extractRoot -Force | Out-Null
    if ($IsWindows) {
        Expand-Archive -LiteralPath $zipPath -DestinationPath $extractRoot -Force
    } else {
        & tar -xJf $zipPath -C $extractRoot
        if ($LASTEXITCODE -ne 0) { throw "Failed to extract $archive" }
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

<#
.SYNOPSIS
    Installs BetterFDM (betterfdm + betterfdmd) for the current Windows user with SHA-256 verification.
.EXAMPLE
    irm https://raw.githubusercontent.com/SimonWIlliams-git/BetterFDM/main/scripts/install.ps1 | iex
.EXAMPLE
    .\install.ps1 -Version v2.0.0 -ExtensionId <CHROME_EXTENSION_ID>
#>
[CmdletBinding()]
param(
    [string]$Version = "latest",
    [string]$InstallDir = (Join-Path $env:LOCALAPPDATA "BetterFDM\bin"),
    [string]$ExtensionId = ""
)

$ErrorActionPreference = "Stop"
$Repo = "SimonWIlliams-git/BetterFDM"
$Target = "x86_64-pc-windows-msvc"

if ([Environment]::Is64BitOperatingSystem -eq $false) {
    throw "BetterFDM prebuilt Windows binaries require 64-bit Windows (x86_64)."
}

if ($Version -eq "latest") {
    Write-Host "Resolving latest BetterFDM release..." -ForegroundColor Cyan
    $release = Invoke-RestMethod -Uri "https://api.github.com/repos/$Repo/releases/latest" -Headers @{ "User-Agent" = "BetterFDM-Installer" }
    $Tag = $release.tag_name
} else {
    $Tag = if ($Version.StartsWith("v")) { $Version } else { "v$Version" }
}

$ArchiveName = "betterfdm-$Tag-$Target.zip"
$BaseUrl = "https://github.com/$Repo/releases/download/$Tag"
$ArchiveUrl = "$BaseUrl/$ArchiveName"
$SumsUrl = "$BaseUrl/SHA256SUMS.txt"

$TempDir = Join-Path ([System.IO.Path]::GetTempPath()) ("betterfdm-install-" + [System.Guid]::NewGuid().ToString("N"))
New-Item -ItemType Directory -Force -Path $TempDir | Out-Null

try {
    $ArchivePath = Join-Path $TempDir $ArchiveName
    $SumsPath = Join-Path $TempDir "SHA256SUMS.txt"

    Write-Host "Downloading $ArchiveName..." -ForegroundColor Cyan
    Invoke-WebRequest -Uri $ArchiveUrl -OutFile $ArchivePath -UseBasicParsing
    Invoke-WebRequest -Uri $SumsUrl -OutFile $SumsPath -UseBasicParsing

    $ExpectedHash = $null
    foreach ($line in Get-Content -Path $SumsPath) {
        if ($line -match '^([0-9a-fA-F]{64})\s+\*?(.+)$') {
            if ($Matches[2].Trim() -eq $ArchiveName) {
                $ExpectedHash = $Matches[1].ToLowerInvariant()
                break
            }
        }
    }
    if (-not $ExpectedHash) {
        throw "Could not find $ArchiveName in SHA256SUMS.txt; aborting."
    }

    $ActualHash = (Get-FileHash -Path $ArchivePath -Algorithm SHA256).Hash.ToLowerInvariant()
    if ($ActualHash -ne $ExpectedHash) {
        throw "SHA-256 verification FAILED! Expected $ExpectedHash, got $ActualHash."
    }
    Write-Host "SHA-256 verified: $ActualHash" -ForegroundColor Green

    $ExtractDir = Join-Path $TempDir "unpacked"
    Expand-Archive -Path $ArchivePath -DestinationPath $ExtractDir -Force

    New-Item -ItemType Directory -Force -Path $InstallDir | Out-Null
    Copy-Item (Join-Path $ExtractDir "betterfdm.exe") (Join-Path $InstallDir "betterfdm.exe") -Force
    Copy-Item (Join-Path $ExtractDir "betterfdmd.exe") (Join-Path $InstallDir "betterfdmd.exe") -Force

    $DataDir = Join-Path $env:LOCALAPPDATA "BetterFDM"
    $ExtSrc = Join-Path $ExtractDir "extensions\chromium"
    if (Test-Path $ExtSrc) {
        $ExtDst = Join-Path $DataDir "extensions\chromium"
        New-Item -ItemType Directory -Force -Path $ExtDst | Out-Null
        Copy-Item -Recurse -Force (Join-Path $ExtSrc "*") $ExtDst
    }

    # Add InstallDir to current user's PATH cleanly if missing.
    $UserPath = [Environment]::GetEnvironmentVariable("Path", "User")
    $Parts = @()
    if ($UserPath) {
        $Parts = $UserPath -split ';' | Where-Object { $_ -and $_.Trim() -ne "" }
    }
    $AlreadyPresent = $Parts | Where-Object { $_.TrimEnd('\') -ieq $InstallDir.TrimEnd('\') }
    if (-not $AlreadyPresent) {
        $NewPath = ($Parts + $InstallDir) -join ';'
        [Environment]::SetEnvironmentVariable("Path", $NewPath, "User")
        $env:Path = "$InstallDir;$env:Path"
        Write-Host "Added $InstallDir to your user PATH." -ForegroundColor Green
    }

    if ($ExtensionId) {
        $HostManifestPath = Join-Path $DataDir "com.betterfdm.host.json"
        $HostJson = @{
            name            = "com.betterfdm.host"
            description     = "BetterFDM v2 Native Messaging Host"
            path            = (Join-Path $InstallDir "betterfdm.exe")
            type            = "stdio"
            allowed_origins = @("chrome-extension://$ExtensionId/")
        } | ConvertTo-Json -Depth 4
        Set-Content -Path $HostManifestPath -Value $HostJson -Encoding UTF8

        foreach ($regRoot in @(
            "HKCU:\Software\Google\Chrome\NativeMessagingHosts\com.betterfdm.host",
            "HKCU:\Software\Microsoft\Edge\NativeMessagingHosts\com.betterfdm.host"
        )) {
            New-Item -Path $regRoot -Force | Out-Null
            Set-ItemProperty -Path $regRoot -Name "(Default)" -Value $HostManifestPath
        }
        Write-Host "Registered Chromium/Edge Native Messaging Host at $HostManifestPath" -ForegroundColor Green
    }

    Write-Host ""
    Write-Host "BetterFDM $Tag installed to $InstallDir" -ForegroundColor Green
    Write-Host "Open a new terminal (or use this one) and run:" -ForegroundColor White
    Write-Host "  betterfdmd --print-token   # Starts daemon + WebUI at http://127.0.0.1:47219/"
    Write-Host "  betterfdm doctor           # Verifies installation & daemon status"
}
finally {
    if (Test-Path $TempDir) {
        Remove-Item -Recurse -Force $TempDir -ErrorAction SilentlyContinue
    }
}

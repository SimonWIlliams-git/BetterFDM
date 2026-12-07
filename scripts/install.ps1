# BetterFDM Windows Installer (Desktop App + CLI + Daemon + Start Menu Shortcut)
# Usage:
#   irm https://raw.githubusercontent.com/SimonWIlliams-git/BetterFDM/main/scripts/install.ps1 | iex
# Optional environment overrides:
#   $env:BETTERFDM_VERSION = "v2.1.0"
#   $env:BETTERFDM_INSTALL_DIR = "$env:LOCALAPPDATA\BetterFDM\bin"
#   $env:BETTERFDM_EXTENSION_ID = "<CHROME_EXTENSION_ID>"

function Install-BetterFDM {
    param(
        [string]$Version = $(if ($env:BETTERFDM_VERSION) { $env:BETTERFDM_VERSION } else { "latest" }),
        [string]$InstallDir = $(if ($env:BETTERFDM_INSTALL_DIR) { $env:BETTERFDM_INSTALL_DIR } else { Join-Path $env:LOCALAPPDATA "BetterFDM\bin" }),
        [string]$ExtensionId = $(if ($env:BETTERFDM_EXTENSION_ID) { $env:BETTERFDM_EXTENSION_ID } else { "" })
    )

    $ErrorActionPreference = "Stop"
    [Net.ServicePointManager]::SecurityProtocol = [Net.SecurityProtocolType]::Tls12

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
        foreach ($bin in @("BetterFDM.exe", "betterfdm.exe", "betterfdmd.exe")) {
            $src = Join-Path $ExtractDir $bin
            if (Test-Path $src) {
                Copy-Item $src (Join-Path $InstallDir $bin) -Force
            }
        }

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

        # Create Start Menu shortcut for the native Desktop App (BetterFDM.exe).
        $DesktopExe = Join-Path $InstallDir "BetterFDM.exe"
        if (Test-Path $DesktopExe) {
            try {
                $StartMenu = Join-Path ([Environment]::GetFolderPath("Programs")) "BetterFDM.lnk"
                $Wsh = New-Object -ComObject WScript.Shell
                $Shortcut = $Wsh.CreateShortcut($StartMenu)
                $Shortcut.TargetPath = $DesktopExe
                $Shortcut.WorkingDirectory = $InstallDir
                $Shortcut.Description = "BetterFDM — High-Speed Rust Transfer Manager"
                $Shortcut.Save()
                Write-Host "Created Start Menu shortcut: BetterFDM" -ForegroundColor Green
            } catch {
                Write-Host "Note: could not create Start Menu shortcut ($_)." -ForegroundColor Yellow
            }
        }

        if ($ExtensionId) {
            $HostManifestPath = Join-Path $DataDir "com.betterfdm.host.json"
            $HostJson = @{
                name            = "com.betterfdm.host"
                description     = "BetterFDM Native Messaging Host"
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
        Write-Host "Press the Windows key and open 'BetterFDM' (or run BetterFDM.exe) to start!" -ForegroundColor White
    }
    finally {
        if (Test-Path $TempDir) {
            Remove-Item -Recurse -Force $TempDir -ErrorAction SilentlyContinue
        }
    }
}

Install-BetterFDM

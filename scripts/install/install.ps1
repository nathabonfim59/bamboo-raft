# Install the bbraft CLI on Windows from a bamboo-raft release.
#
#   irm https://github.com/nathabonfim59/bamboo-raft/releases/latest/download/install.ps1 | iex
#
# It downloads checksums.txt and the zip for this CPU, checks the zip's
# SHA-256, puts bbraft.exe in %LOCALAPPDATA%\Programs\bbraft and adds that
# folder to the user's PATH. No administrator rights are needed. To remove it,
# delete the folder and its PATH entry.
#
# Environment: BBRAFT_VERSION (X.Y.Z, default the latest), BBRAFT_INSTALL_DIR;
# BBRAFT_INSTALL_BASE replaces the releases URL and BBRAFT_INSTALL_ARCH the
# CPU (amd64, arm64), both for tests and mirrors.
& {
    $ErrorActionPreference = 'Stop'
    $ProgressPreference = 'SilentlyContinue'
    # Windows PowerShell 5.1 may not offer TLS 1.2 by default.
    if ($PSVersionTable.PSEdition -eq 'Desktop') {
        [Net.ServicePointManager]::SecurityProtocol = [Net.ServicePointManager]::SecurityProtocol -bor [Net.SecurityProtocolType]::Tls12
    }
    function Say([string]$msg) { Write-Host "bbraft install: $msg" }

    $base = if ($env:BBRAFT_INSTALL_BASE) { $env:BBRAFT_INSTALL_BASE } else { 'https://github.com/nathabonfim59/bamboo-raft/releases' }
    $version = "$env:BBRAFT_VERSION".TrimStart('v')
    if ($version -and $version -notmatch '^[0-9]+\.[0-9]+\.[0-9]+[0-9A-Za-z.+-]*$') {
        throw "bbraft install: BBRAFT_VERSION wants X.Y.Z, got '$version'"
    }
    $onWindows = ($PSVersionTable.PSEdition -eq 'Desktop') -or $IsWindows
    $arch = $env:BBRAFT_INSTALL_ARCH
    if (-not $arch) {
        $cpu = if ($env:PROCESSOR_ARCHITEW6432) { $env:PROCESSOR_ARCHITEW6432 } else { $env:PROCESSOR_ARCHITECTURE }
        $arch = switch ($cpu) {
            'AMD64' { 'amd64' }
            'ARM64' { 'arm64' }
            default { throw "bbraft install: no Windows build for '$cpu'" }
        }
    }
    $dir = $env:BBRAFT_INSTALL_DIR
    if (-not $dir) {
        if (-not $env:LOCALAPPDATA) { throw 'bbraft install: LOCALAPPDATA is not set; set BBRAFT_INSTALL_DIR' }
        $dir = Join-Path $env:LOCALAPPDATA 'Programs\bbraft'
    }
    $url = if ($version) { "$base/download/v$version" } else { "$base/latest/download" }

    $tmp = Join-Path ([IO.Path]::GetTempPath()) ("bbraft-install-" + [guid]::NewGuid())
    New-Item -ItemType Directory -Path $tmp | Out-Null
    try {
        $sums = Join-Path $tmp 'checksums.txt'
        try { Invoke-WebRequest -UseBasicParsing -Uri "$url/checksums.txt" -OutFile $sums }
        catch { throw "bbraft install: cannot download $url/checksums.txt ($($_.Exception.Message))" }

        $pattern = "^([0-9a-f]{64})  (bbraft_[0-9A-Za-z.+-]+_windows_$arch\.zip)$"
        $match = Get-Content $sums | ForEach-Object { [regex]::Match($_, $pattern) } | Where-Object Success | Select-Object -First 1
        if (-not $match) { throw "bbraft install: the release has no bbraft_*_windows_$arch.zip" }
        $want = $match.Groups[1].Value
        $file = $match.Groups[2].Value

        Say "downloading $file"
        $zip = Join-Path $tmp $file
        try { Invoke-WebRequest -UseBasicParsing -Uri "$url/$file" -OutFile $zip }
        catch { throw "bbraft install: cannot download $url/$file ($($_.Exception.Message))" }
        $got = (Get-FileHash -Algorithm SHA256 -Path $zip).Hash.ToLowerInvariant()
        if ($got -ne $want) { throw "bbraft install: $file SHA-256 $got does not match checksums.txt ($want); nothing installed" }

        $x = Join-Path $tmp 'x'
        Expand-Archive -Path $zip -DestinationPath $x -Force
        $exe = Join-Path $x 'bbraft.exe'
        if (-not (Test-Path -LiteralPath $exe)) { throw "bbraft install: $file holds no bbraft.exe" }

        New-Item -ItemType Directory -Force -Path $dir | Out-Null
        $target = Join-Path $dir 'bbraft.exe'
        # A running bbraft.exe cannot be overwritten, but it can be renamed.
        if (Test-Path -LiteralPath $target) { Move-Item -Force -LiteralPath $target -Destination "$target.old" }
        Copy-Item -LiteralPath $exe -Destination $target
        Remove-Item -Force -LiteralPath "$target.old" -ErrorAction SilentlyContinue

        $installed = & $target --version
        if ($LASTEXITCODE -ne 0) { throw "bbraft install: $target does not run" }
        Say "installed $target ($installed)"

        if ($onWindows) {
            $userPath = [Environment]::GetEnvironmentVariable('Path', 'User')
            $parts = @("$userPath" -split ';' | Where-Object { $_ })
            if ($parts -notcontains $dir) {
                [Environment]::SetEnvironmentVariable('Path', (@($parts) + $dir) -join ';', 'User')
                Say "added $dir to your PATH; open a new terminal to use bbraft"
            }
            if (($env:Path -split ';') -notcontains $dir) { $env:Path = "$env:Path;$dir" }
        }
        Say 'next: bbraft login   (with the API URL and key your admin gave you)'
    }
    finally {
        Remove-Item -Recurse -Force -LiteralPath $tmp -ErrorAction SilentlyContinue
    }
}

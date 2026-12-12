param([switch]$Once)
$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'

$handoff = '\\wsl.localhost\Ubuntu\var\lib\dicom136-handoff'
$destination = '\\172.17.250.136\'+[char]0x7f51+[char]0x7edc+[char]0x901a+[char]0x4fe1+'\dicom_download\from217'
$receipts = 'D:\Research-Outbox\dicom136'
$health = 'G:\Network-Maintenance\H211-Boot\h136-share.json'
$success = 'STAGED_ONLY_MANUAL_COPY_REQUIRED'
$limits = @{File=4MB; Total=32MB; Count=1000}
$mutex = [Threading.Mutex]::new($false, 'Global\ResearchH136WindowsHandoff')
try { $owned = $mutex.WaitOne(0) } catch [Threading.AbandonedMutexException] { $owned = $true }
if (!$owned) { $mutex.Dispose(); exit 0 }

function Assert-PlainPath($path, [bool]$directory) {
    $item = Get-Item -LiteralPath $path -Force
    if ($item.PSIsContainer -ne $directory -or ($item.Attributes -band [IO.FileAttributes]::ReparsePoint)) {
        throw 'UNSAFE_PATH'
    }
    return $item
}

function Write-Atomic($path, $text) {
    $temporary = $path + '.' + [guid]::NewGuid().ToString('N') + '.partial'
    [IO.File]::WriteAllText($temporary, $text, [Text.UTF8Encoding]::new($false))
    try {
        if ([IO.File]::Exists($path)) {
            $null = Assert-PlainPath $path $false
            [IO.File]::Replace($temporary, $path, [NullString]::Value)
        } else { [IO.File]::Move($temporary, $path) }
    } finally { if ([IO.File]::Exists($temporary)) { [IO.File]::Delete($temporary) } }
}

function Get-ProjectParts([string]$name) {
    if ($name.Length -gt 160 -or $name -notmatch '^[^\\/]+(?:/[^\\/]+)*$') { throw 'PACKAGE_PATH' }
    $parts = $name.Split('/')
    foreach ($part in $parts) {
        if ($part -match '^[.]|[ .]$|[\x00-\x1f<>:"|?*]|^(CON|PRN|AUX|NUL|COM[0-9¹²³]|LPT[0-9¹²³])(?:\.|$)') {
            throw 'PACKAGE_PATH'
        }
    }
    return $parts
}

function Verify-File($path, $record) {
    $info = Assert-PlainPath $path $false
    if ($info.Length -ne $record.bytes -or $info.Length -gt $limits.File -or
        (Get-FileHash -LiteralPath $path -Algorithm SHA256).Hash -ne $record.sha256) {
        throw 'FILE_CHECKSUM'
    }
}

function Copy-Package($release) {
    $source = Join-Path "$handoff\ready" $release
    $final = Join-Path $destination $release
    $exists = [IO.Directory]::Exists($final)
    $output = if ($exists) { $final } else { Join-Path $destination ('.partial-' + $release) }
    $null = Assert-PlainPath $source $true
    foreach ($name in 'READY.json','MANIFEST.json','READ_ME_FIRST.txt') {
        if ((Assert-PlainPath (Join-Path $source $name) $false).Length -gt 512KB) { throw 'METADATA_LIMIT' }
    }
    $metadata = [IO.File]::ReadAllText((Join-Path $source 'MANIFEST.json'))
    $ready = [IO.File]::ReadAllText((Join-Path $source 'READY.json'))
    $manifest = ConvertFrom-Json $metadata
    $proof = ConvertFrom-Json $ready
    if ($proof.release -cne $release -or $proof.state -cne $success -or
        $manifest.project -cne 'dicom_download' -or $manifest.target -cne '136_MANUAL_STAGING_ONLY') { throw 'HANDOFF_SCOPE' }
    $files = @($manifest.files.PSObject.Properties)
    if (!$files.Count -or $files.Count -gt $limits.Count -or $proof.files -ne $files.Count) { throw 'FILE_COUNT' }
    if (!$exists -and ![IO.Directory]::Exists($output)) {
        $count = 0
        foreach ($entry in [IO.Directory]::EnumerateFileSystemEntries($destination)) {
            $count++
            if ($count -ge 256) { throw 'STAGING_RETENTION_LIMIT' }
        }
        [IO.Directory]::CreateDirectory($output) | Out-Null
    }
    $null = Assert-PlainPath $output $true
    $total = 0
    foreach ($file in $files) {
        $parts = @(Get-ProjectParts $file.Name)
        $record = $file.Value
        if ($record.bytes -lt 0 -or $record.bytes -gt $limits.File -or $record.sha256 -cnotmatch '^[0-9a-f]{64}$') { throw 'FILE_LIMIT' }
        $total += $record.bytes
        if ($total -gt $limits.Total) { throw 'TOTAL_LIMIT' }
        $from = $source
        $to = $output
        foreach ($part in @('project') + @($parts | Select-Object -SkipLast 1)) {
            $from = Join-Path $from $part
            $to = Join-Path $to $part
            $null = Assert-PlainPath $from $true
            if (!$exists -and ![IO.Directory]::Exists($to)) { [IO.Directory]::CreateDirectory($to) | Out-Null }
            $null = Assert-PlainPath $to $true
        }
        $from = Join-Path $from $parts[-1]
        $to = Join-Path $to $parts[-1]
        Verify-File $from $record
        if (!$exists -and ![IO.File]::Exists($to)) {
            $temporary = $to + '.' + [guid]::NewGuid().ToString('N') + '.partial'
            try {
                [IO.File]::Copy($from, $temporary, $false)
                Verify-File $temporary $record
                [IO.File]::Move($temporary, $to)
            } finally { if ([IO.File]::Exists($temporary)) { [IO.File]::Delete($temporary) } }
        }
        Verify-File $to $record
    }
    if ($total -ne $proof.bytes) { throw 'TOTAL_MISMATCH' }
    if (!$exists) {
        Write-Atomic (Join-Path $output 'MANIFEST.json') $metadata
        Write-Atomic (Join-Path $output 'READ_ME_FIRST.txt') ([IO.File]::ReadAllText((Join-Path $source 'READ_ME_FIRST.txt')))
        Write-Atomic (Join-Path $output 'READY.json') $ready
        [IO.Directory]::Move($output, $final)
    } else {
        $existingReady = Join-Path $final 'READY.json'
        $null = Assert-PlainPath $existingReady $false
        $prior = [IO.File]::ReadAllText($existingReady) | ConvertFrom-Json
        $priorManifest = Join-Path $final 'MANIFEST.json'
        $null = Assert-PlainPath $priorManifest $false
        if ([IO.File]::ReadAllText($priorManifest) -cne $metadata -or $prior.release -cne $release -or $prior.state -cne $success) { throw 'DESTINATION_CONFLICT' }
    }
    return $ready
}

try {
    do {
        $result = 'READY'
        $completed = 0
        $failed = 0
        try {
            $null = Assert-PlainPath $destination $true
            $null = Assert-PlainPath $receipts $true
            $null = Assert-PlainPath "$handoff\ready" $true
            $null = Assert-PlainPath "$handoff\status" $true
            $statuses = @(Get-ChildItem -LiteralPath "$handoff\status" -File | Sort-Object LastWriteTime)
            foreach ($entry in $statuses) {
                if ($entry.Name -cnotmatch '^dicom136-([0-9a-f]{64})\.status\.json$') { continue }
                $release = $Matches[1]
                $targetReceipt = Join-Path $receipts $entry.Name
                try {
                    $null = Assert-PlainPath (Join-Path "$handoff\status" $entry.Name) $false
                    $localReceipt = [IO.File]::ReadAllText((Join-Path "$handoff\status" $entry.Name))
                    $status = ConvertFrom-Json $localReceipt
                    if ($status.release -cne $release) { throw 'STATUS_IDENTITY' }
                    if ([IO.File]::Exists($targetReceipt)) {
                        $null = Assert-PlainPath $targetReceipt $false
                        $old = [IO.File]::ReadAllText($targetReceipt)
                        if (($old | ConvertFrom-Json).state -eq $success) { continue }
                    } else { $old = $null }
                    if ($status.state -eq $success) {
                        $localReceipt = Copy-Package $release
                        $completed++
                    } elseif ($status.state -ne 'WAITING_OR_REJECTED') { throw 'STATUS_VALUE' }
                    if ($old -cne $localReceipt) { Write-Atomic $targetReceipt $localReceipt }
                } catch { $failed++ }
            }
        } catch { $result = 'SHARE_OR_HANDOFF_UNAVAILABLE' }
        Write-Atomic $health (@{result=$result; updated_utc=[datetime]::UtcNow.ToString('o'); copied=$completed; pending_errors=$failed} | ConvertTo-Json -Compress)
        if (!$Once) { Start-Sleep -Seconds 10 }
    } while (!$Once)
} finally { $mutex.ReleaseMutex(); $mutex.Dispose() }

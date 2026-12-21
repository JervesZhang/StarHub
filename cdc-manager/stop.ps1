$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $MyInvocation.MyCommand.Path
$PidFile = Join-Path $Root "logs\cdc-manager.pid"

if (-not (Test-Path $PidFile)) {
    Write-Host "cdc-manager not running (no pid file)"
    exit 1
}

$ProcId = (Get-Content $PidFile -ErrorAction SilentlyContinue | Select-Object -First 1)
if (-not $ProcId) {
    Remove-Item $PidFile -Force -ErrorAction SilentlyContinue
    Write-Host "cdc-manager not running (empty pid file)"
    exit 1
}

$Proc = Get-Process -Id $ProcId -ErrorAction SilentlyContinue
if (-not $Proc) {
    Remove-Item $PidFile -Force -ErrorAction SilentlyContinue
    Write-Host "cdc-manager not running (stale pid=$ProcId)"
    exit 1
}

Stop-Process -Id $ProcId -ErrorAction SilentlyContinue
$Proc.WaitForExit(5000) | Out-Null
if (-not $Proc.HasExited) {
    Stop-Process -Id $ProcId -Force -ErrorAction SilentlyContinue
}
Remove-Item $PidFile -Force -ErrorAction SilentlyContinue
Write-Host "cdc-manager stopped pid=$ProcId"

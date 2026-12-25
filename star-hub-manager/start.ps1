param(
    [switch]$Foreground
)

$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location $Root

$LogDir = Join-Path $Root "logs"
New-Item -ItemType Directory -Force -Path $LogDir | Out-Null
$PidFile = Join-Path $LogDir "star-hub-manager.pid"
$StartupLog = Join-Path $LogDir "startup.log"

$VenvPython = Join-Path $Root ".venv\Scripts\python.exe"
if (Test-Path $VenvPython) {
    $Python = $VenvPython
} else {
    $cmd = Get-Command python -ErrorAction SilentlyContinue
    if (-not $cmd) {
        Write-Error "python not found; create .venv first"
        exit 1
    }
    $Python = $cmd.Source
}

if (Test-Path $PidFile) {
    $OldPid = (Get-Content $PidFile -ErrorAction SilentlyContinue | Select-Object -First 1)
    if ($OldPid -and (Get-Process -Id $OldPid -ErrorAction SilentlyContinue)) {
        Write-Host "star-hub-manager already running pid=$OldPid"
        exit 1
    }
    Remove-Item $PidFile -Force -ErrorAction SilentlyContinue
}

$RunPy = Join-Path $Root "run.py"
if ($Foreground) {
    & $Python $RunPy
    exit $LASTEXITCODE
}

$StartupErr = Join-Path $LogDir "startup.err"
$Proc = Start-Process -FilePath $Python -ArgumentList $RunPy -WorkingDirectory $Root `
    -RedirectStandardOutput $StartupLog -RedirectStandardError $StartupErr `
    -WindowStyle Hidden -PassThru
$Proc.Id | Set-Content -Path $PidFile -Encoding ascii
Start-Sleep -Milliseconds 400
if ($Proc.HasExited) {
    Write-Error "start failed, see $StartupLog and $LogDir\star-hub-manager.log"
    Remove-Item $PidFile -Force -ErrorAction SilentlyContinue
    exit 1
}
Write-Host "star-hub-manager started pid=$($Proc.Id) log=$LogDir\star-hub-manager.log"

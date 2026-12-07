# start_live.ps1 - demonstration temps reel de bout en bout, par MICRO-BATCHS
#   Kafka (events) -> Bronze -> Silver -> Features -> Scoring PCA -> Kafka (predictions) -> API -> front
#
# Chaque micro-lot lu dans Kafka traverse les 4 couches avant le lot suivant : on n'attend
# pas la fin des evenements (src\streaming_pipeline_live.py, Spark Structured Streaming).
#
# Usage (venv actif, Docker/Kafka demarre : docker compose up -d) :
#   .\start_live.ps1                       # 60 msg/s, lots de 3 s : ~15 min pour les 54000 lignes
#   .\start_live.ps1 -Rate 200             # plus rapide
#   .\start_live.ps1 -TriggerSeconds 5     # lots plus gros, moins frequents
#   .\start_live.ps1 -Rate 20 -Limit 3000  # test court
#   .\start_live.ps1 -NoReset              # ne vide pas les topics (reprise)
#   .\start_live.ps1 -Engine python        # scorer Python sans Spark (pas de Bronze/Silver/Features)
#   $env:IG_MONITOR_DIR = "D:\IndustrialGuard\monitoring"  # dossier partagé métriques API/pipeline
#   $env:IG_ALERT_WEBHOOK = "https://..."                  # webhook Slack/Teams optionnel
#
# Remet les topics a zero, relance l'API (un vieux processus sur le port 8000 est arrete),
# demarre le front sur http://localhost:5173, le pipeline micro-batch, puis le producer.
param(
  [int]$Rate = 60,
  [int]$Limit = 0,
  [double]$TriggerSeconds = 5,
  [int]$MaxOffsets = 5000,
  [ValidateSet("spark","python")][string]$Engine = "spark",
  [ValidateSet("replay","live")][string]$Mode = "replay",
  [switch]$NoFront,
  [switch]$NoReset
)

$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot
$root = $PSScriptRoot
$logs = Join-Path $root "data\logs"
New-Item -ItemType Directory -Force -Path $logs | Out-Null

# ---- 1. Environnement (le producer utilise Spark pour lire la source)
$py = (Get-Command python).Source
if ($py -notlike "*\.venv\*") { throw "Activez le venv avant de lancer ce script : .\.venv\Scripts\Activate.ps1" }
$env:SPARK_LOCAL_IP = "127.0.0.1"
$env:HADOOP_HOME = "C:\hadoop"
if ($env:PATH -notlike "*C:\hadoop\bin*") { $env:PATH = "C:\hadoop\bin;" + $env:PATH }
$env:PYSPARK_PYTHON = $py
$env:PYSPARK_DRIVER_PYTHON = $py
$env:PYTHONUNBUFFERED = "1"
if ([string]::IsNullOrWhiteSpace($env:IG_CHECKPOINT_ROOT)) {
  $env:IG_CHECKPOINT_ROOT = Join-Path $env:LOCALAPPDATA "IndustrialGuard\checkpoints"
}
if ($env:IG_CHECKPOINT_ROOT -match '^(hdfs|viewfs|s3a?|s3n|abfss?|wasbs?|gs|adl)://') {
  if ([string]::IsNullOrWhiteSpace($env:IG_STATE_DIR)) {
    $env:IG_STATE_DIR = Join-Path $env:LOCALAPPDATA "IndustrialGuard\pipeline-state"
  }
  $env:IG_STATE_DIR = [System.IO.Path]::GetFullPath($env:IG_STATE_DIR)
  New-Item -ItemType Directory -Force -Path $env:IG_STATE_DIR | Out-Null
  if (-not $NoReset) {
    throw "Le reset automatique ne peut pas effacer un checkpoint distant. Utilisez -NoReset apres avoir prepare les topics et le checkpoint."
  }
} else {
  $env:IG_CHECKPOINT_ROOT = [System.IO.Path]::GetFullPath($env:IG_CHECKPOINT_ROOT)
  New-Item -ItemType Directory -Force -Path $env:IG_CHECKPOINT_ROOT | Out-Null
  if (-not [string]::IsNullOrWhiteSpace($env:IG_STATE_DIR)) {
    $env:IG_STATE_DIR = [System.IO.Path]::GetFullPath($env:IG_STATE_DIR)
  }
}
if ([string]::IsNullOrWhiteSpace($env:IG_MONITOR_DIR)) {
  $env:IG_MONITOR_DIR = Join-Path $root "data\monitoring"
}
$env:IG_MONITOR_DIR = [System.IO.Path]::GetFullPath($env:IG_MONITOR_DIR)
$monitorDir = $env:IG_MONITOR_DIR
New-Item -ItemType Directory -Force -Path $monitorDir | Out-Null

# ---- 2. Kafka doit tourner
$kafka = docker ps --filter "name=industrialguard-kafka" --format "{{.Status}}"
if (-not $kafka -or $kafka -notlike "Up*") { throw "Kafka ne tourne pas. Lancez : docker compose up -d" }

# ---- 3. Liberer les ports (un ancien API / front peut tenir le port et servir une vieille version)
function Free-Port([int]$port) {
  $owners = Get-NetTCPConnection -LocalPort $port -State Listen -ErrorAction SilentlyContinue |
            Select-Object -ExpandProperty OwningProcess -Unique
  foreach ($id in $owners) {
    $p = Get-Process -Id $id -ErrorAction SilentlyContinue
    if ($p -and $p.ProcessName -match "python|uvicorn|node|cmd") {
      Write-Host "Port $port : arret de $($p.ProcessName) (PID $id)" -ForegroundColor Yellow
      & taskkill /PID $id /T /F | Out-Null
    } elseif ($p) {
      throw "Le port $port est utilise par $($p.ProcessName) (PID $id). Fermez-le puis relancez."
    }
  }
}
Free-Port 8000
if (-not $NoFront) { Free-Port 5173 }

# ---- 4. Remise a zero des topics (AVANT de demarrer l'API)
if (-not $NoReset) {
  Write-Host "== Remise a zero des donnees live et des topics" -ForegroundColor Cyan
  & "$root\reset_live.ps1"
  Set-Location $root
}

$started = @()
function Stop-All {
  foreach ($id in $script:started) { & taskkill /PID $id /T /F 2>$null | Out-Null }
  $script:started = @()
}

try {
  # ---- 5. API
  Write-Host "== API (mode $Mode)" -ForegroundColor Cyan
  Write-Host "Checkpoint : $env:IG_CHECKPOINT_ROOT"
  $env:IG_MODE = $Mode
  $api = Start-Process -FilePath $py -PassThru -WindowStyle Hidden -WorkingDirectory $root `
    -ArgumentList @("-m","uvicorn","api_backend:app","--app-dir","src","--port","8000") `
    -RedirectStandardOutput (Join-Path $logs "api.out.log") -RedirectStandardError (Join-Path $logs "api.err.log")
  $started += $api.Id

  $ready = $false
  for ($i = 0; $i -lt 40 -and -not $ready; $i++) {
    Start-Sleep -Seconds 1
    try {
      $h = Invoke-RestMethod -Uri "http://127.0.0.1:8000/api/health" -TimeoutSec 2
      if ($h.api -eq "ok" -and $h.kafka -match "^Connect") { $ready = $true }
    } catch { }
  }
  if (-not $ready) { throw "L'API ne repond pas ou n'est pas connectee a Kafka. Voir data\logs\api.err.log" }
  Write-Host "API prete : http://127.0.0.1:8000/docs"
  Write-Host "Supervision partagee : $monitorDir"

  # ---- 6. Front
  if (-not $NoFront) {
    Write-Host "== Front" -ForegroundColor Cyan
    $front = Join-Path $root "frontend"
    if (-not (Test-Path (Join-Path $front "node_modules"))) {
      Write-Host "npm install (premiere fois)..."
      Start-Process -FilePath "cmd.exe" -ArgumentList "/c","npm install" -WorkingDirectory $front -Wait -WindowStyle Hidden
    }
    $fe = Start-Process -FilePath "cmd.exe" -PassThru -WindowStyle Hidden -WorkingDirectory $front `
      -ArgumentList "/c","npm run dev -- --port 5173 --strictPort" `
      -RedirectStandardOutput (Join-Path $logs "front.out.log") -RedirectStandardError (Join-Path $logs "front.err.log")
    $started += $fe.Id
    Start-Sleep -Seconds 4
  }

  # ---- 7. Traitement temps reel (micro-batchs Spark, ou scorer Python)
  if ($Engine -eq "spark") {
    $trigger = $TriggerSeconds.ToString([System.Globalization.CultureInfo]::InvariantCulture)
    Write-Host "== Pipeline micro-batch (Spark) : un lot toutes les $trigger s, $MaxOffsets messages max" -ForegroundColor Cyan
    $tag = "pipeline"; $readyPattern = "\[pipeline\] pret"; $readyTimeout = 240
    $workerArgs = @("-u","src\streaming_pipeline_live.py","--trigger-seconds",$trigger,"--max-offsets","$MaxOffsets",
      "--require-durable-checkpoint")
  } else {
    Write-Host "== Scorer temps reel (Python, sans Spark)" -ForegroundColor Cyan
    Write-Host "Attention : le mode Python ne publie pas les métriques de retard du pipeline Spark." -ForegroundColor Yellow
    $tag = "scorer"; $readyPattern = "\[scorer\] pret"; $readyTimeout = 60
    $workerArgs = @("-u","src\live_scorer.py")
  }
  $workerOut = Join-Path $logs "$tag.out.log"
  $worker = Start-Process -FilePath $py -PassThru -WindowStyle Hidden -WorkingDirectory $root `
    -ArgumentList $workerArgs `
    -RedirectStandardOutput $workerOut -RedirectStandardError (Join-Path $logs "$tag.err.log")
  $started += $worker.Id

  $up = $false
  for ($i = 0; $i -lt $readyTimeout -and -not $up; $i++) {
    Start-Sleep -Seconds 1
    if ($worker.HasExited) { throw "Le traitement s'est arrete. Voir data\logs\$tag.err.log et $tag.out.log" }
    if ((Test-Path $workerOut) -and (Select-String -Path $workerOut -Pattern $readyPattern -Quiet)) { $up = $true }
  }
  if (-not $up) { throw "Le traitement n'est pas pret apres $readyTimeout s. Voir data\logs\$tag.err.log" }
  Write-Host "Traitement pret (suivi des lots : Get-Content data\logs\$tag.out.log -Wait)."

  if ($Engine -eq "spark") {
    $monitorReady = $false
    for ($i = 0; $i -lt 20 -and -not $monitorReady; $i++) {
      try {
        $monitor = Invoke-RestMethod -Uri "http://127.0.0.1:8000/api/pipeline/lag" -TimeoutSec 2
        $monitorReady = ($monitor.stale -eq $false -and $monitor.status -ne "unknown" -and $monitor.updated_at)
      } catch { }
      if (-not $monitorReady) { Start-Sleep -Seconds 1 }
    }
    if (-not $monitorReady) {
      throw "Le pipeline a demarre mais l'API ne voit pas de metriques recentes dans $monitorDir. Verifiez IG_MONITOR_DIR et data\logs\pipeline.err.log."
    }
    Write-Host "Supervision active : retard $($monitor.lag.offsets) message(s), état $($monitor.status)." -ForegroundColor Green
    if ([string]::IsNullOrWhiteSpace($env:IG_ALERT_WEBHOOK)) {
      Write-Host "Notifications externes non configurées (IG_ALERT_WEBHOOK absent) ; alertes visibles dans les logs et l'historique API." -ForegroundColor Yellow
    }
  }

  if (-not $NoFront) { Start-Process "http://localhost:5173/streaming" }

  # ---- 8. Producer (au premier plan : on voit l'avancement)
  Write-Host "== Producer a $Rate msg/s" -ForegroundColor Cyan
  $prodArgs = @("src\producer_hai_live.py", "--rate", "$Rate")
  if ($Limit -gt 0) { $prodArgs += @("--limit", "$Limit") }
  & $py @prodArgs
  if ($LASTEXITCODE -ne 0) { throw "Le producer a echoue (code $LASTEXITCODE)." }

  # ---- 9. On attend que le scorer ait tout publie
  $expected = if ($Limit -gt 0) { $Limit - 1 } else { 53999 }
  Write-Host "Attente de la fin du scoring ($expected predictions)..."
  $total = 0
  for ($i = 0; $i -lt 180; $i++) {
    try { $total = (Invoke-RestMethod -Uri "http://127.0.0.1:8000/api/predictions/metrics" -TimeoutSec 3).total_predictions } catch { }
    if ($total -ge $expected) { break }
    Start-Sleep -Seconds 1
  }
  Write-Host "Predictions recues par l'API : $total / $expected" -ForegroundColor Green
  Write-Host "Le tableau de bord reste actif. Appuyez sur Entree pour tout arreter."
  [void](Read-Host)
}
finally {
  Write-Host "Arret des processus..." -ForegroundColor Yellow
  Stop-All
}

# nettoyage.ps1 - supprime les fichiers inutiles d'IndustrialGuard_Streaming
# A lancer depuis la racine du projet. Par defaut : SIMULATION (rien n'est supprime).
#   .\nettoyage.ps1                      -> affiche ce qui serait supprime (liste sure)
#   .\nettoyage.ps1 -Apply               -> supprime la liste sure
#   .\nettoyage.ps1 -Apply -Obsolete     -> supprime aussi les fichiers probablement obsoletes
#   .\nettoyage.ps1 -Apply -Regenerables -> supprime aussi caches, dist et node_modules (npm install les recree)
param([switch]$Apply, [switch]$Obsolete, [switch]$Regenerables)
$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

# --- 1. Liste SURE : dossiers vides, doublons, restes du template Vite, scripts jamais appeles
$sure = @(
  "src\models", "src\processing",                       # dossiers vides
  "src\streaming_kafka_hai.py",                         # doublon de streaming_kafka.py (port 9092 obsolete)
  "src\test_spark.py", "src\batch_parquet.py",          # jamais references
  "delete-hai-events.json",                             # purge de l'ancien topic hai-events
  "frontend\src\assets", "frontend\public\icons.svg"    # template Vite non utilise
)
# --- 2. Probablement obsoletes (verifiez avant)
$obsoletes = @(
  "run_live_pipeline.ps1",                              # remplace par start_live.ps1 + streaming_pipeline_live.py
  "src\streaming_kafka_live.py", "src\streaming_temporal_features_live.py", "src\streaming_detect_live.py",
  "src\evaluate_replay_0155.py",                         # experience seuil 0,155
  "src\prepare_ml_dataset.py", "src\split_ml_dataset.py", "src\check_split_ml.py",   # chaine ML "86 features" non temporelle
  "src\check_hai_sampling_rate.py", "src\download_weather.py",
  "src\diag_api_ingest.py", "src\diag_worker.py",
  "data\ml\hai_86_features", "data\ml\train_86_features", "data\ml\validation_86_features", "data\ml\test_86_features",
  "data\alerts\hai_test1_alerts_0155", "data\alerts\hai_test1_alerts_0155_replay",
  "data\features\hai_temporal_stream"
)
# --- 3. Regenerables
$regen = @(".pytest_cache", "src\__pycache__", "tests\__pycache__", "frontend\dist", "frontend\node_modules")

$cibles = @($sure)
if ($Obsolete)     { $cibles += $obsoletes }
if ($Regenerables) { $cibles += $regen }

foreach ($c in $cibles) {
  if (Test-Path $c) {
    if ($Apply) { Remove-Item -Recurse -Force $c; Write-Host "supprime : $c" -ForegroundColor Yellow }
    else        { Write-Host "[simulation] supprimerait : $c" }
  }
}

# --- 4. test mal range : src\test_api_backend.py -> tests\
if (Test-Path "src\test_api_backend.py") {
  if ($Apply) { Move-Item "src\test_api_backend.py" "tests\test_api_backend.py"; Write-Host "deplace : src\test_api_backend.py -> tests\" -ForegroundColor Yellow }
  else        { Write-Host "[simulation] deplacerait : src\test_api_backend.py -> tests\" }
}

# --- 5. dependance front inutilisee
if ($Apply) { Push-Location frontend; npm uninstall axios; Pop-Location }
else        { Write-Host "[simulation] lancerait : npm uninstall axios (dans frontend\)" }

if (-not $Apply) { Write-Host "`nSimulation terminee. Relancez avec -Apply pour supprimer." -ForegroundColor Cyan }

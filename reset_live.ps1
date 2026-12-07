# reset_live.ps1 - remet a zero la chaine LIVE (ne touche pas a l'ancienne chaine test1)
# Usage :
#   .\reset_live.ps1               -> efface tout, y compris le topic events (il faudra relancer le producer)
#   .\reset_live.ps1 -KeepEvents   -> garde le topic events (si le producer a deja envoye exactement 54000 messages)
# A lancer depuis la racine du projet, apres avoir arrete l'API, le producer et les jobs Spark.
param([switch]$KeepEvents)

$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

$KAFKA = "industrialguard-kafka"
$TOPICS = "/opt/kafka/bin/kafka-topics.sh"
$BOOT  = "localhost:9094"

Write-Host "== 1/3 Suppression des dossiers de donnees live"
$dirs = @(
  "data\bronze\industrialguard_live",
  "data\silver\industrialguard_live",
  "data\features\industrialguard_live",
  "data\alerts\industrialguard_live",
  "data\monitoring"
)
foreach ($d in $dirs) {
  if (Test-Path $d) { Remove-Item -Recurse -Force $d; Write-Host "  supprime : $d" }
}

Write-Host "== 2/3 Suppression des checkpoints live"
# Racine des checkpoints : IG_CHECKPOINT_ROOT si definie (stockage durable), sinon data\stream_checkpoint
$ckptRoot = if ($env:IG_CHECKPOINT_ROOT) { $env:IG_CHECKPOINT_ROOT } else { "data\stream_checkpoint" }
if ($ckptRoot -match '^(hdfs|viewfs|s3a?|s3n|abfss?|wasbs?|gs|adl)://') {
  Write-Warning "Checkpoint distant ($ckptRoot) NON supprime : videz-le avec l'outil du stockage (hdfs dfs -rm -r, aws s3 rm --recursive...), dossiers industrialguard_live*."
} else {
  Write-Host "  racine : $ckptRoot"
  Get-ChildItem $ckptRoot -Directory -ErrorAction SilentlyContinue |
    Where-Object { $_.Name -like "industrialguard_live*" } |
    ForEach-Object { Remove-Item -Recurse -Force $_.FullName; Write-Host "  supprime : $($_.Name)" }
}
if ($env:IG_STATE_DIR -and (Test-Path $env:IG_STATE_DIR)) { Remove-Item -Recurse -Force $env:IG_STATE_DIR; Write-Host "  supprime : $env:IG_STATE_DIR" }

Write-Host "== 3/3 Topics Kafka"
$ledgerTopic = if ($env:IG_KAFKA_BATCH_LEDGER_TOPIC) {
  $env:IG_KAFKA_BATCH_LEDGER_TOPIC
} else {
  "industrialguard.live.predictions.batch-ledger"
}
$ledgerReplicationFactor = if ($env:IG_KAFKA_LEDGER_REPLICATION_FACTOR) {
  $env:IG_KAFKA_LEDGER_REPLICATION_FACTOR
} else {
  "1"
}
$toDelete = @("industrialguard.live.replay", "industrialguard.live.predictions", $ledgerTopic)
if (-not $KeepEvents) { $toDelete += "industrialguard.live.events" }
foreach ($t in $toDelete) {
  docker exec $KAFKA $TOPICS --bootstrap-server $BOOT --delete --if-exists --topic $t 2>$null | Out-Null
  Write-Host "  supprime : $t"
}
Start-Sleep -Seconds 5   # la suppression de topic est asynchrone

$toCreate = @("industrialguard.live.predictions")
if (-not $KeepEvents) { $toCreate += "industrialguard.live.events" }
foreach ($t in $toCreate) {
  docker exec $KAFKA $TOPICS --bootstrap-server $BOOT --create --if-not-exists --topic $t --partitions 1 --replication-factor 1
}
docker exec $KAFKA $TOPICS --bootstrap-server $BOOT --create --if-not-exists --topic $ledgerTopic `
  --partitions 1 --replication-factor $ledgerReplicationFactor --config cleanup.policy=compact

if ($KeepEvents) { Write-Host "Topic events conserve." }
Write-Host "Reset termine."

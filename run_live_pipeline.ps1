# run_live_pipeline.ps1 - Bronze -> Silver -> Features -> Scoring -> Kafka (predictions)
# A lancer APRES la fin du producer ET apres reset_live.ps1 (-KeepEvents si le topic events contient deja 54000 messages).
$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot
$env:SPARK_LOCAL_IP = "127.0.0.1"   # evite les erreurs de reseau Spark/py4j au demarrage sous Windows

# Environnement Windows (perdu a chaque nouveau terminal si non defini de facon permanente)
$env:HADOOP_HOME = "C:\hadoop"
if ($env:PATH -notlike "*C:\hadoop\bin*") { $env:PATH = "C:\hadoop\bin;" + $env:PATH }
# Spark doit lancer ses workers avec le Python du venv (sinon il appelle l'alias Microsoft Store et echoue)
$py = (Get-Command python).Source
if ($py -notlike "*\.venv\*") { throw "Activez le venv avant de lancer ce script : .\.venv\Scripts\Activate.ps1" }
$env:PYSPARK_PYTHON = $py
$env:PYSPARK_DRIVER_PYTHON = $py
# Affiche la vraie cause si un worker Python plante (sinon Spark ne dit que "crashed")
$env:PYSPARK_SUBMIT_ARGS = "--conf spark.python.worker.faulthandler.enabled=true --conf spark.sql.execution.pyspark.udf.faulthandler.enabled=true pyspark-shell"

# Docker/Kafka tourne dans un conteneur : on ne tue ici que les JVM Java locales (restes de Spark).
function Stop-LeftoverSpark {
  Get-Process java -ErrorAction SilentlyContinue | Stop-Process -Force -ErrorAction SilentlyContinue
  Start-Sleep -Seconds 5
}

function Step($title, $cmd) {
  Write-Host ""; Write-Host "=== $title ===" -ForegroundColor Cyan
  Stop-LeftoverSpark
  Invoke-Expression $cmd
  if ($LASTEXITCODE -ne 0) { throw "Echec de l'etape : $title" }
}

# Controle prealable : le topic events doit contenir exactement 54000 messages
$off = docker exec industrialguard-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9094 --topic industrialguard.live.events
$count = [int](($off | Select-Object -First 1) -split ":")[-1]
Write-Host "Messages dans industrialguard.live.events : $count (attendu : 54000)"
if ($count -ne 54000) {
  throw "Le topic events contient $count messages. Lancez .\reset_live.ps1 puis python src\producer_hai_live.py --rate 500."
}

Step "1/4 Kafka -> Bronze" "python src\streaming_kafka_live.py --available-now"

$n = python -c "import pandas as pd; print(len(pd.read_parquet('data/bronze/industrialguard_live')))"
Write-Host "Lignes Bronze : $n (attendu : 54000)"
if ([int]$n -ne 54000) { throw "Bronze incomplet ou duplique ($n lignes)." }

Step "2/4 Bronze -> Silver"    "python src\prepare_silver_live.py"
Step "3/4 Silver -> Features"  "python src\streaming_temporal_features_live.py --available-now"
Step "4/4 Scoring PCA -> Parquet + Kafka" "python src\streaming_detect_live.py --available-now --kafka"

$o = docker exec industrialguard-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9094 --topic industrialguard.live.predictions
Write-Host "Messages dans le topic predictions : $o  (attendu : ...:0:53999)" -ForegroundColor Green

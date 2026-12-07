# nettoyage_data.ps1 - retire hai-test2 des fichiers generes (data\ est ignore par Git, donc a faire en local)
# A lancer depuis la racine du projet.
$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot
$m = "data\models\hai_pca_residual"

# 1. resultats test2 devenus sans objet
Remove-Item "$m\test2_metrics.json" -ErrorAction SilentlyContinue

# 2. alert_policy.json : retire la cle confirmed_on
$p = "$m\alert_policy.json"
if (Test-Path $p) {
  $j = Get-Content $p -Raw | ConvertFrom-Json
  $j.PSObject.Properties.Remove("confirmed_on")
  $j | ConvertTo-Json | Set-Content $p -Encoding UTF8
}

# 3. caches et sorties anciennes (regenerables / experiences terminees)
Remove-Item "$m\scores_cache.npz" -ErrorAction SilentlyContinue      # contient des scores test2 ; tune_alert_policy.py le recalcule
Remove-Item "$m\alert_policy_report.json" -ErrorAction SilentlyContinue  # idem : relancez python src\tune_alert_policy.py --refresh
foreach ($d in "data\ml\hai_86_features","data\ml\train_86_features","data\ml\validation_86_features","data\ml\test_86_features",
               "data\alerts\hai_test1_alerts_0155","data\alerts\hai_test1_alerts_0155_replay","data\features\hai_temporal_stream") {
  if (Test-Path $d) { Remove-Item -Recurse -Force $d; Write-Host "supprime : $d" }
}

# 4. (optionnel) fichiers bruts test2 : decommentez pour les supprimer
# Remove-Item "data\raw\industrial\hai\hai-23.05\hai-test2.csv","data\raw\industrial\hai\hai-23.05\label-test2.csv" -ErrorAction SilentlyContinue
Write-Host "Termine. Relancez ensuite : python src\tune_alert_policy.py --refresh  (regenere rapport et cache sans test2)"

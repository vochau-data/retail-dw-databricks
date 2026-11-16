# Day toan bo file JSON trong landing\dummyjson len Volume tren Databricks
# Chay tu thu muc retail_dw_databricks:  .\scripts\upload_to_volume.ps1
$Source = "landing\dummyjson"
$Target = "dbfs:/Volumes/retail_dw/bronze/landing/dummyjson"

Write-Host "Uploading $Source -> $Target"
databricks fs cp -r $Source $Target --overwrite -p free

Write-Host "`nFiles on Volume:"
foreach ($entity in "products", "users", "carts") {
    Write-Host "--- $entity"
    databricks fs ls "$Target/$entity" -p free
}
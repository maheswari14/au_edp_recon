param([Parameter(Mandatory=$True)] [ValidateNotNull()][string] $env = "na")

$script_location = $PSScriptRoot
$spark_build_dir = "dist"
$current_location = Get-Location
$spark_config_dir = "dist\config\spark"
$sql_config_dir = "dist\config\sql"
$airflow_dir = "dist\airflow"
 
if (Test-Path -LiteralPath "$($script_location)\dist") {
    "Build directory found.Proceeding" }
else {
    Write-Error "No build artifacts found"
}
$targetbucket = switch ( $env )
    {
        dev { 'aug-edp-datapipeline-dev' }
        tst { 'aug-edp-datapipeline-tst' }
        int { 'aug-edp-datapipeline-int' }
        stg { 'aug-edp-datapipeline-stg' }
        prd { 'aug-edp-datapipeline-prd' }
    }

Write-Output "Deploying Configs"
aws s3 cp $script_location\$spark_config_dir s3://$targetbucket/config/spark/ --recursive
aws s3 cp $script_location\$sql_config_dir s3://$targetbucket/config/sql/ --recursive

$mwaatargetbucket = switch ( $env )
    {
        dev { 'dev-data-platform-mwaa-bucket' }
        tst { 'tst-data-platform-mwaa-bucket' }
        stg { 'stg-data-platform-mwaa-bucket' }
        prd { 'prd-data-platform-mwaa-bucket' }
    }
$mwaakms = switch ( $env )
    {
        dev { 'arn:aws:kms:ap-southeast-2:981861455358:key/3ee95d34-f54c-4bdc-acf0-ae51e9f0d274' }
        tst { 'arn:aws:kms:ap-southeast-2:981861455358:key/3ee95d34-f54c-4bdc-acf0-ae51e9f0d274' }
        stg { 'arn:aws:kms:ap-southeast-2:038388977749:key/7ad85695-48f1-4bd3-83b5-756bced4b7b2' }
        prd { 'arn:aws:kms:ap-southeast-2:038388977749:key/7ad85695-48f1-4bd3-83b5-756bced4b7b2' }
    }


"Deploying to Managed Airflow"
aws s3 cp $script_location\$airflow_dir\mwaadags\ s3://$mwaatargetbucket/dags/ --recursive --sse aws:kms --sse-kms-key-id $mwaakms
"Reconciliation Deployment complete..."
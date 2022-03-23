param([Parameter(Mandatory=$True)] [ValidateNotNull()][string] $env = "na")

$script_location = $PSScriptRoot
$spark_build_dir = "dist"
$current_location = Get-Location

 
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


aws s3 cp $script_location\$spark_build_dir\lib\ s3://$targetbucket/lib/ --recursive
aws s3 cp $script_location\$spark_build_dir\job\ s3://$targetbucket/job/ --recursive
aws s3 cp $script_location\$spark_build_dir\config\ s3://$targetbucket/config/spark/common/ --recursive
aws s3 cp $script_location\$spark_build_dir\wheel\ s3://$targetbucket/lib/ --recursive

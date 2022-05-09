# Usage : ./build.ps1 <-build pg1200>

param([Parameter(Mandatory=$False)][string] $build = "")
$script_location = $PSScriptRoot
$spark_build_dir = "dist"
$spark_config_dir = "dist\config\spark"
$sql_config_dir = "dist\config\sql"
$mwaairflow_dir = "dist\airflow\mwaadags"
$current_location = Get-Location

if (Test-Path -LiteralPath "$($script_location)\dist") {
    "Directory dist exists.Removing to setup fresh distribution"
    Remove-Item "$($script_location)\dist" -Recurse
    "Successfully removed dist directory"
}

New-Item -Path $script_location -Name $spark_config_dir  -ItemType "directory"
New-Item -Path $script_location -Name $sql_config_dir  -ItemType "directory"
New-Item -Path $script_location -Name $mwaairflow_dir -ItemType "directory"

########################################################
### Copy  spark and sql configs  #######################
Copy-Item -Path  $script_location\config\spark\* -Destination $script_location\$spark_config_dir\ -Recurse
Copy-Item -Path  $script_location\config\sql\* -Destination $script_location\$sql_config_dir\ -Recurse
Copy-Item -Path  $script_location\dags\* -Destination $mwaairflow_dir\ -Recurse
########################################################
# Usage : ./build.ps1 <-build pg1200>

param([Parameter(Mandatory=$False)][string] $build = "")
$script_location = $PSScriptRoot
$spark_build_dir = "dist"
$wheel_dir = "dist\wheel"
$current_location = Get-Location
if (Test-Path -LiteralPath "$($script_location)\dist") {
    "Directory dist exists.Removing to setup fresh distribution"
    Remove-Item "$($script_location)\dist" -Recurse
    "Successfully removed dist directory"
}

New-Item -Path $script_location -Name $spark_build_dir -ItemType "directory"
#########################################################

#### Prepare python shared library module ##############
New-Item -Path $script_location -Name $spark_build_dir\lib -ItemType "directory"
if ($PSBoundParameters.ContainsKey('build')) {
$build_ver = "_$($build)"
}
python $script_location\src\package.py "$($script_location)\$($spark_build_dir)\lib\core$($build_ver).zip" core
python $script_location\setup.py bdist_wheel -d $wheel_dir
# Compress-Archive -Path $script_location\src\core -DestinationPath $script_location\$spark_build_dir\lib\core.zip -compressionlevel nocompression
### Copy any external libraries  #######################
Copy-Item -Path  $script_location\src\lib\* -Destination $script_location\$spark_build_dir\lib\
########################################################
### Copy any spark jobs  #######################
New-Item -Path $script_location -Name $spark_build_dir\job -ItemType "directory"
Copy-Item -Path  $script_location\src\job\* -Destination $script_location\$spark_build_dir\job\
########################################################

########################################################
### Copy any spark configs  #######################
New-Item -Path $script_location -Name $spark_build_dir\config -ItemType "directory"
Copy-Item -Path  $script_location\src\config\* -Destination $script_location\$spark_build_dir\config\

########################################################
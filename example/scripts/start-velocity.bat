@echo off
setlocal

rem cd to the directory of the calling wrapper, not this script
if "%NOMAD_SERVER_DIR%"=="" cd /d "%~dp0"
if not "%NOMAD_SERVER_DIR%"=="" cd /d "%NOMAD_SERVER_DIR%"

set JAR=velocity.jar
set PROJECT=velocity
if "%VELOCITY_VERSION%"=="" set VELOCITY_VERSION=3.4.0-SNAPSHOT
if "%MEMORY%"=="" set MEMORY=512M

set REBUILD_PLUGIN=false
for %%A in (%*) do (
    if "%%A"=="--rebuild-plugin" set REBUILD_PLUGIN=true
)

if exist "%JAR%" goto check_plugin

echo ==^> velocity.jar not found, downloading Velocity %VELOCITY_VERSION%...

powershell -NoProfile -Command ^
    "$builds = (Invoke-RestMethod 'https://api.papermc.io/v2/projects/%PROJECT%/versions/%VELOCITY_VERSION%/builds').builds;" ^
    "$b = $builds[$builds.Count - 1].build;" ^
    "$name = '%PROJECT%-%VELOCITY_VERSION%-' + $b + '.jar';" ^
    "$url = 'https://api.papermc.io/v2/projects/%PROJECT%/versions/%VELOCITY_VERSION%/builds/' + $b + '/downloads/' + $name;" ^
    "Write-Host '==^> Downloading build' $b;" ^
    "Invoke-WebRequest -Uri $url -OutFile '%JAR%'"

if not exist "%JAR%" (
    echo ERROR: Download failed.
    echo Download manually from https://papermc.io/downloads/velocity
    exit /b 1
)
echo ==^> Download complete

:check_plugin
set PLUGIN_JAR=plugins\nomad-velocity-plugin-0.1.0.jar
if "%REBUILD_PLUGIN%"=="true" goto build_plugin
if exist "%PLUGIN_JAR%" goto start

:build_plugin
set PLUGIN_SRC=..\..\velocity-plugin
if exist "%PLUGIN_SRC%\build.gradle.kts" (
    echo ==^> Building nomad Velocity plugin...
    pushd "%PLUGIN_SRC%"
    call gradle build -q
    popd
    if not exist "plugins" mkdir plugins
    copy "%PLUGIN_SRC%\build\libs\nomad-velocity-plugin-0.1.0.jar" "%PLUGIN_JAR%" >nul
    echo ==^> Plugin installed
) else (
    echo WARNING: nomad Velocity plugin source not found
    echo          Build it with: cd velocity-plugin ^& gradle build
)

:start
echo ==^> Starting Velocity proxy (%MEMORY% heap)
java -Xms%MEMORY% -Xmx%MEMORY% -jar "%JAR%"

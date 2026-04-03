@echo off
setlocal

cd /d "%~dp0"

set JAR=velocity.jar
set PROJECT=velocity
if "%VELOCITY_VERSION%"=="" set VELOCITY_VERSION=3.4.0-SNAPSHOT
if "%MEMORY%"=="" set MEMORY=512M

if exist "%JAR%" goto check_plugin

echo ==^> velocity.jar not found, downloading Velocity %VELOCITY_VERSION%...

for /f "delims=" %%B in ('powershell -NoProfile -Command ^
    "$r = Invoke-RestMethod 'https://api.papermc.io/v2/projects/%PROJECT%/versions/%VELOCITY_VERSION%/builds'; ^
     $b = $r.builds[-1].build; Write-Output $b"') do set BUILD=%%B

if "%BUILD%"=="" (
    echo ERROR: Could not determine latest build number.
    echo Download manually from https://papermc.io/downloads/velocity
    exit /b 1
)

set FILENAME=%PROJECT%-%VELOCITY_VERSION%-%BUILD%.jar
set URL=https://api.papermc.io/v2/projects/%PROJECT%/versions/%VELOCITY_VERSION%/builds/%BUILD%/downloads/%FILENAME%

echo ==^> Downloading build #%BUILD%: %FILENAME%
powershell -NoProfile -Command "Invoke-WebRequest -Uri '%URL%' -OutFile '%JAR%'"
echo ==^> Download complete

:check_plugin
set PLUGIN_JAR=plugins\nomad-velocity-plugin-0.1.0.jar
if exist "%PLUGIN_JAR%" goto start

set PLUGIN_SRC=..\..\velocity-plugin
if exist "%PLUGIN_SRC%\build.gradle.kts" (
    echo ==^> Building nomad Velocity plugin...
    pushd "%PLUGIN_SRC%"
    call gradlew.bat build -q
    popd
    copy "%PLUGIN_SRC%\build\libs\nomad-velocity-plugin-0.1.0.jar" "%PLUGIN_JAR%" >nul
    echo ==^> Plugin installed
) else (
    echo WARNING: nomad Velocity plugin not found in plugins\
    echo          Build it with: cd velocity-plugin ^& gradlew build
)

:start
echo ==^> Starting Velocity proxy (%MEMORY% heap)
java -Xms%MEMORY% -Xmx%MEMORY% -jar "%JAR%"

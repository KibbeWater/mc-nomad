@echo off
setlocal

rem cd to the directory of the calling wrapper, not this script
if "%NOMAD_SERVER_DIR%"=="" cd /d "%~dp0"
if not "%NOMAD_SERVER_DIR%"=="" cd /d "%NOMAD_SERVER_DIR%"

set JAR=server.jar
set PROJECT=paper
if "%MC_VERSION%"=="" set MC_VERSION=1.21.11
if "%MEMORY%"=="" set MEMORY=1G

if exist "%JAR%" goto start

echo ==^> server.jar not found, downloading Paper %MC_VERSION%...

powershell -NoProfile -Command ^
    "$builds = (Invoke-RestMethod 'https://api.papermc.io/v2/projects/%PROJECT%/versions/%MC_VERSION%/builds').builds;" ^
    "$b = $builds[$builds.Count - 1].build;" ^
    "$name = '%PROJECT%-%MC_VERSION%-' + $b + '.jar';" ^
    "$url = 'https://api.papermc.io/v2/projects/%PROJECT%/versions/%MC_VERSION%/builds/' + $b + '/downloads/' + $name;" ^
    "Write-Host '==^> Downloading build' $b;" ^
    "Invoke-WebRequest -Uri $url -OutFile '%JAR%'"

if not exist "%JAR%" (
    echo ERROR: Download failed.
    echo Download manually from https://papermc.io/downloads/paper
    exit /b 1
)
echo ==^> Download complete

:start
echo ==^> Starting MC server (%MEMORY% heap)
java -Xms%MEMORY% -Xmx%MEMORY% -jar "%JAR%" --nogui

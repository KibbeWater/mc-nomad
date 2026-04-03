@echo off
setlocal

cd /d "%~dp0"

set JAR=server.jar
set PROJECT=paper
if "%MC_VERSION%"=="" set MC_VERSION=1.21.4
if "%MEMORY%"=="" set MEMORY=1G

if exist "%JAR%" goto start

echo ==^> server.jar not found, downloading Paper %MC_VERSION%...

:: Get latest build number via PowerShell
for /f "delims=" %%B in ('powershell -NoProfile -Command ^
    "$r = Invoke-RestMethod 'https://api.papermc.io/v2/projects/%PROJECT%/versions/%MC_VERSION%/builds'; ^
     $b = $r.builds[-1].build; Write-Output $b"') do set BUILD=%%B

if "%BUILD%"=="" (
    echo ERROR: Could not determine latest build number.
    echo Download manually from https://papermc.io/downloads/paper
    exit /b 1
)

set FILENAME=%PROJECT%-%MC_VERSION%-%BUILD%.jar
set URL=https://api.papermc.io/v2/projects/%PROJECT%/versions/%MC_VERSION%/builds/%BUILD%/downloads/%FILENAME%

echo ==^> Downloading build #%BUILD%: %FILENAME%
powershell -NoProfile -Command "Invoke-WebRequest -Uri '%URL%' -OutFile '%JAR%'"
echo ==^> Download complete

:start
echo ==^> Starting homelab MC server (%MEMORY% heap)
java -Xms%MEMORY% -Xmx%MEMORY% -jar "%JAR%" --nogui

param(
    [switch]$RunTests,
    [switch]$RunServer,
    [int]$Port = 8080,
    [int]$Workers = 4,
    [string]$RustUrl = "http://localhost:8090",
    [switch]$Clean
)

$ErrorActionPreference = "Stop"

$RootDir = Split-Path -Parent $PSScriptRoot
$MainSrcDir = Join-Path $RootDir "src\main\java"
$TestSrcDir = Join-Path $RootDir "src\test\java"
$BuildDir = Join-Path $RootDir "build"
$MainOutDir = Join-Path $BuildDir "main"
$TestOutDir = Join-Path $BuildDir "test"

if ($Clean -and (Test-Path $BuildDir)) {
    Write-Host "Cleaning build directory: $BuildDir"
    Remove-Item -Recurse -Force $BuildDir
}

New-Item -ItemType Directory -Force -Path $MainOutDir | Out-Null
New-Item -ItemType Directory -Force -Path $TestOutDir | Out-Null

$javac = Get-Command javac -ErrorAction SilentlyContinue
if (-not $javac) {
    Write-Error "javac not found in PATH. Please install JDK 17 or later and ensure javac is on PATH."
    exit 1
}

$java = Get-Command java -ErrorAction SilentlyContinue
if (-not $java) {
    Write-Error "java not found in PATH. Please install JDK 17 or later and ensure java is on PATH."
    exit 1
}

Write-Host "Collecting main Java sources..."
$MainSources = Get-ChildItem -Path $MainSrcDir -Recurse -Filter "*.java" | ForEach-Object { $_.FullName }
if ($MainSources.Count -eq 0) {
    Write-Error "No Java source files found in $MainSrcDir"
    exit 1
}

$MainArgFile = Join-Path $BuildDir "main-sources.txt"
$MainSources | Set-Content -Path $MainArgFile -Encoding UTF8

Write-Host "Compiling $($MainSources.Count) main source files into $MainOutDir..."
& javac --release 17 -encoding UTF-8 -Xlint:unchecked -d $MainOutDir "@$MainArgFile"
if ($LASTEXITCODE -ne 0) {
    Write-Error "Main compilation failed with exit code $LASTEXITCODE"
    exit $LASTEXITCODE
}

Write-Host "Collecting test Java sources..."
$TestSources = Get-ChildItem -Path $TestSrcDir -Recurse -Filter "*.java" | ForEach-Object { $_.FullName }
if ($TestSources.Count -gt 0) {
    $TestArgFile = Join-Path $BuildDir "test-sources.txt"
    $TestSources | Set-Content -Path $TestArgFile -Encoding UTF8

    Write-Host "Compiling $($TestSources.Count) test source files into $TestOutDir..."
    & javac --release 17 -encoding UTF-8 -Xlint:unchecked -cp $MainOutDir -d $TestOutDir "@$TestArgFile"
    if ($LASTEXITCODE -ne 0) {
        Write-Error "Test compilation failed with exit code $LASTEXITCODE"
        exit $LASTEXITCODE
    }
}

Write-Host "Build succeeded."

if ($RunTests) {
    Write-Host "Running NexusFlow test suite..."
    & java -cp "$MainOutDir;$TestOutDir" dev.nexusflow.TestRunner
    if ($LASTEXITCODE -ne 0) {
        Write-Error "Tests failed with exit code $LASTEXITCODE"
        exit $LASTEXITCODE
    }
}

if ($RunServer) {
    Write-Host "Starting NexusFlow java-worker on port $Port with $Workers workers..."
    & java -cp $MainOutDir dev.nexusflow.Main --port $Port --workers $Workers --rust-url $RustUrl
    exit $LASTEXITCODE
}

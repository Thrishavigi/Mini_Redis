$ErrorActionPreference = 'Stop'

# Try to find javac in common Java installation locations
$javacExe = $null

# Check in order of preference
$searchPaths = @(
    'C:\Program Files\Java\jdk-26.0.1\bin\javac.exe',
    'C:\Program Files\Java\latest\jdk-26\bin\javac.exe',
    'C:\Program Files\Common Files\Oracle\Java\javapath\javac.exe'
)

foreach ($path in $searchPaths) {
    if (Test-Path $path) {
        $javacExe = $path
        break
    }
}

# If still not found, search recursively
if (-not $javacExe) {
    $found = Get-ChildItem -Path "C:\Program Files\Java" -Recurse -Filter "javac.exe" -ErrorAction SilentlyContinue | Select-Object -First 1
    if ($found) {
        $javacExe = $found.FullName
    }
}

if (-not $javacExe) {
    Write-Host "ERROR: Java Development Kit (JDK) not found." -ForegroundColor Red
    Write-Host "Java appears to be installed but the script cannot locate javac.exe" -ForegroundColor Yellow
    Write-Host "Please run: Get-ChildItem -Path 'C:\Program Files\Java' -Recurse -Filter 'javac.exe'" -ForegroundColor Cyan
    exit 1
}

# Extract the JDK directory from javac path (e.g., C:\Program Files\Java\jdk-26.0.1\bin\javac.exe -> C:\Program Files\Java\jdk-26.0.1)
$jdkDir = Split-Path -Parent (Split-Path -Parent $javacExe)
$javaExe = Join-Path $jdkDir "bin\java.exe"

if (-not (Test-Path $javaExe)) {
    Write-Host "ERROR: java.exe not found at $javaExe" -ForegroundColor Red
    exit 1
}

$projectRoot = Split-Path -Parent $MyInvocation.MyCommand.Path
$buildDir = Join-Path $projectRoot 'build\classes'
$sourceRoot = Join-Path $projectRoot 'src\main\java'

New-Item -ItemType Directory -Force -Path $buildDir | Out-Null

$sources = Get-ChildItem -Path $sourceRoot -Recurse -Filter *.java | ForEach-Object { $_.FullName }

if (-not $sources) {
    throw 'No Java source files were found.'
}

Write-Host "Compiling with $javacExe..." -ForegroundColor Cyan
& $javacExe -encoding UTF-8 -d $buildDir $sources

$port = if ($args[0]) { $args[0] } else { '6379' }
Write-Host "Starting MiniRedis on port $port..." -ForegroundColor Cyan
& $javaExe -cp $buildDir com.example.miniredis.MiniRedisServer @args



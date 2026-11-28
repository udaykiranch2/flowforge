param([switch]$Observability, [switch]$DependenciesOnly)

$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
$local = Join-Path $root '.local'
$envFile = Join-Path $local 'compose.env'
[void][IO.Directory]::CreateDirectory($local)

if (!(Test-Path -LiteralPath $envFile)) {
    $db = [Guid]::NewGuid().ToString('N')
    $demo = [Guid]::NewGuid().ToString('N')
    $other = [Guid]::NewGuid().ToString('N')
    $worker = [Guid]::NewGuid().ToString('N')
    $settings = @(
        "FLOWFORGE_DB_PASSWORD=$db"
        "FLOWFORGE_TENANT_KEYS=demo=$demo,other=$other"
        "FLOWFORGE_WORKER_KEY=$worker"
    )
    [IO.File]::WriteAllLines($envFile, $settings)
}

$workerLine = Get-Content -LiteralPath $envFile | Where-Object { $_.StartsWith('FLOWFORGE_WORKER_KEY=') }
[IO.File]::WriteAllText((Join-Path $local 'worker-key'), $workerLine.Substring('FLOWFORGE_WORKER_KEY='.Length))

Push-Location -LiteralPath $root
try {
    $composeOptions = @('--env-file', $envFile)
    if ($Observability) { $composeOptions += @('--profile', 'observability') }
    if ($DependenciesOnly) {
        docker compose @composeOptions up -d --wait postgres kafka
        if ($LASTEXITCODE -eq 0) { docker compose @composeOptions run --rm kafka-topics }
    } else {
        docker compose @composeOptions up --build -d
    }
    if ($LASTEXITCODE -ne 0) { throw "Docker Compose exited with code $LASTEXITCODE" }
} finally {
    Pop-Location
}

Write-Output "Credentials are in $envFile"
if (!$DependenciesOnly) { Write-Output 'Dashboard  http://localhost:8080' }

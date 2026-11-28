param([switch]$CrashWorker, [string]$BaseUrl = 'http://localhost:8080')

$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
$envFile = Join-Path $root '.local/compose.env'
$keyLine = Get-Content -LiteralPath $envFile | Where-Object { $_.StartsWith('FLOWFORGE_TENANT_KEYS=demo=') }
if (!$keyLine) { throw 'Run infrastructure/start-local.ps1 to generate a demo key first.' }
$key = $keyLine.Substring('FLOWFORGE_TENANT_KEYS=demo='.Length).Split(',')[0]
$headers = @{ 'X-API-Key' = $key }

function Invoke-FlowForge($method, $path, $body = $null, $requestHeaders = $headers) {
    $options = @{ Uri = "$BaseUrl$path"; Method = $method; Headers = $requestHeaders; TimeoutSec = 8 }
    if ($null -ne $body) {
        $options.ContentType = 'application/json'
        $options.Body = $body
    }
    foreach ($result in (Invoke-RestMethod @options)) {
        $result
    }
}

function Invoke-Compose([string[]]$actions) {
    docker compose --env-file $envFile @actions
    if ($LASTEXITCODE -ne 0) { throw "Docker Compose exited with code $LASTEXITCODE" }
}

Push-Location -LiteralPath $root
try {
    if ($CrashWorker) {
        Invoke-Compose @('up', '-d', '--no-deps', '--scale', 'worker=1', 'worker')
    }
    $payload = Get-Content -Raw -LiteralPath (Join-Path $root 'docs/order-workflow.json')
    if ($CrashWorker) {
        $definition = $payload | ConvertFrom-Json
        $definition.tasks[0] | Add-Member -NotePropertyName 'timeoutSeconds' -NotePropertyValue 45
        $payload = $definition | ConvertTo-Json -Depth 8 -Compress
    }
    $workflow = Invoke-FlowForge POST '/workflows' $payload
    $inputData = if ($CrashWorker) {
        @{ taskOptions = @{ 'validate-order' = @{ delayMs = 15_000 } } }
    } else { @{} }
    $inputBody = @{ version = $workflow.version; input = $inputData } | ConvertTo-Json -Depth 8 -Compress
    $startHeaders = $headers.Clone()
    $startHeaders['Idempotency-Key'] = [Guid]::NewGuid().ToString()
    $run = Invoke-FlowForge POST "/workflows/$($workflow.id)/runs" $inputBody $startHeaders
    Write-Output "Run $($run.id)"

    $deadline = [DateTimeOffset]::UtcNow.AddSeconds(105)
    $killed = $false
    $attempts = 0
    do {
        $state = Invoke-FlowForge GET "/runs/$($run.id)"
        $tasks = @(Invoke-FlowForge GET "/runs/$($run.id)/tasks")
        $first = $tasks | Where-Object { $_.id -eq 'validate-order' }
        if ($CrashWorker -and $first.status -eq 'RUNNING' -and !$killed) {
            Write-Output "Killing worker during fenced attempt $($first.fencingToken)"
            Invoke-Compose @('kill', 'worker')
            $killed = $true
            Invoke-Compose @('up', '-d', '--no-deps', '--scale', 'worker=2', 'worker')
        }
        if ($first.attempt -gt $attempts) {
            $attempts = $first.attempt
            Write-Output "Validate order attempt $attempts, fencing token $($first.fencingToken)"
        }
        if ($state.status -in @('SUCCEEDED', 'FAILED', 'CANCELLED')) { break }
        Start-Sleep -Milliseconds 400
    } while ([DateTimeOffset]::UtcNow -lt $deadline)

    $tasks | Select-Object id, status, attempt, fencingToken, error | Format-Table -AutoSize
    if ($state.status -ne 'SUCCEEDED') { throw "Run ended in $($state.status)" }
    if ($CrashWorker -and (!$killed -or $attempts -lt 2)) { throw 'No recovered attempt was observed.' }
} finally {
    try {
        if ($CrashWorker) { Invoke-Compose @('up', '-d', '--no-deps', '--scale', 'worker=2', 'worker') }
    } finally {
        Pop-Location
    }
}

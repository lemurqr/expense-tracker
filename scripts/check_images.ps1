# Read installed image IDs only. No container changes or database connections.
$ErrorActionPreference = 'Stop'
Push-Location (Split-Path -Parent $PSScriptRoot)
try {
    foreach ($service in 'web', 'db') {
        $container = @(docker compose ps -q $service)
        if ($LASTEXITCODE -ne 0) { throw 'Cannot read Compose status. Check Docker Desktop access.' }
        if ($container.Count -ne 1) { throw "Expected one running $service container. Scan incomplete." }
        $imageId = docker container inspect --format '{{.Image}}' $container[0]
        if ($LASTEXITCODE -ne 0 -or $imageId -notmatch '^sha256:[a-f0-9]{64}$') {
            throw "Cannot identify the running $service image."
        }
        Write-Host "Checking $service ($($imageId.Substring(7,12)))"
        if ($service -eq 'db') {
            docker compose exec -T db postgres --version
            if ($LASTEXITCODE -ne 0) { throw 'Cannot read the PostgreSQL version.' }
        }
        $json = docker scout cves --format sarif "local://$imageId" | Out-String
        if ($LASTEXITCODE -ne 0) { throw "Docker Scout did not finish checking $service." }
        $report = $json | ConvertFrom-Json
        if (@($report.runs).Count -ne 1 -or $null -eq $report.runs[0].results) {
            throw "Unexpected Docker Scout report for $service."
        }
        $run = $report.runs[0]
        $findings = foreach ($result in $run.results) {
            $rule = $run.tool.driver.rules[$result.ruleIndex]
            if (!$rule -or $rule.id -ne $result.ruleId) { throw 'Unexpected Scout rule format.' }
            [PSCustomObject]@{
                Severity = $rule.properties.cvssV3_severity
                Advisory = $rule.id
                Package = ($rule.properties.purls -join ', ') -replace '\?[^,]*', ''
                Fix = $rule.properties.fixed_version
            }
        }
        Write-Host "$service - $(@($run.results).Count) reported findings"
        $findings | Group-Object Severity | Select-Object Name, Count | Format-Table -AutoSize
        $findings | Where-Object { $_.Severity -in 'CRITICAL','HIGH' -or !$_.Severity } |
            Sort-Object Severity, Package | Format-Table -AutoSize -Wrap
    }
} finally {
    Pop-Location
}

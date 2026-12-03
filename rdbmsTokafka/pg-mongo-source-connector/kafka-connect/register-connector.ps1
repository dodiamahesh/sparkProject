# Manage the pg-mongo-source connector on the Kafka Connect worker (REST API).
# Usage:
#   .\register-connector.ps1            -> create / update (PUT config from pg-mongo-source.json)
#   .\register-connector.ps1 status     -> connector + task state (first line of the error if FAILED)
#   .\register-connector.ps1 restart    -> restart connector and task
#   .\register-connector.ps1 delete     -> delete the connector (offsets stay in Kafka, the slot stays in the DB)
param([string]$Action = "apply")

$connect = "http://localhost:8083"
$name = "pg-mongo-source"

function Show-Status {
    $s = Invoke-RestMethod "$connect/connectors/$name/status"
    "{0,-20} connector={1,-8} tasks={2}" -f $name, $s.connector.state, (($s.tasks | ForEach-Object { $_.state }) -join ",")
    foreach ($t in $s.tasks) { if ($t.state -eq "FAILED") { "   ERROR: " + ($t.trace -split "`n")[0] } }
}

switch ($Action) {
    "apply" {
        $file = Join-Path $PSScriptRoot "$name.json"
        Invoke-RestMethod -Method Put -Uri "$connect/connectors/$name/config" -ContentType "application/json" -InFile $file | Out-Null
        "applied $name"
        Start-Sleep -Seconds 5
        Show-Status
    }
    "status"  { Show-Status }
    "restart" {
        Invoke-RestMethod -Method Post -Uri "$connect/connectors/$name/restart?includeTasks=true" | Out-Null
        Start-Sleep -Seconds 5
        Show-Status
    }
    "delete"  { Invoke-RestMethod -Method Delete -Uri "$connect/connectors/$name" | Out-Null; "deleted $name" }
    default   { throw "Unknown action '$Action' (apply | status | restart | delete)" }
}

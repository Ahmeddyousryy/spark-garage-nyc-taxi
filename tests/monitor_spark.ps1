$logFile = ".\tests\benchmark.csv"

# Create CSV header
"Timestamp,Container,CPU_Percent,Memory_Usage,Network_IO,Block_IO" |
    Set-Content $logFile

Write-Host "Monitoring Docker containers..."
Write-Host "Press Ctrl+C to stop."

while ($true) {

    $timestamp = Get-Date -Format "yyyy-MM-dd HH:mm:ss"

    $stats = docker stats --no-stream `
        --format "{{.Name}},{{.CPUPerc}},{{.MemUsage}},{{.NetIO}},{{.BlockIO}}"

    foreach ($line in $stats) {
        "$timestamp,$line" | Add-Content $logFile
    }

    Start-Sleep -Seconds 1
}

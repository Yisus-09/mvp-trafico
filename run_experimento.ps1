# Uso: .\run_experimento.ps1 -Workers 1 -Sensors 20 -Interval 0.5 -Duration 60
param([int]$Workers = 3, [int]$Sensors = 20, [double]$Interval = 0.5, [int]$Duration = 60)

docker compose build
docker compose up -d rabbitmq postgres dashboard
docker compose up -d --scale worker=$Workers worker
Start-Sleep -Seconds 8

# limpiar datos de la corrida anterior (misma carga y seed para comparar modelos)
docker compose exec -T postgres psql -U traffic -d traffic -c "TRUNCATE alerts, results, events, sim_runs RESTART IDENTITY CASCADE;"

Write-Host "Workers: $Workers | Sensores/via: $Sensors | Intervalo: $Interval s | Duracion: $Duration s"
docker compose run --rm -e SEED=42 -e SENSORS_PER_ROAD=$Sensors -e INTERVAL=$Interval -e DURATION=$Duration simulator

Write-Host "`n--- Uso de recursos (docker stats) ---"
docker stats --no-stream --format "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}"

Start-Sleep -Seconds 10   # tiempo para drenar la cola
docker compose run --rm simulator python metrics.py

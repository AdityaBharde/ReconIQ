# Run from the project root with Kafka, ingestion and the Bronze image ready.
$ErrorActionPreference = 'Stop'
$name = 'bronze-test-' + [guid]::NewGuid().ToString('N').Substring(0,12)
$options = @('--no-deps','-e',"BRONZE_DATASET=$name",'-e',"BRONZE_TOPICS=$name",
             '-e','BRONZE_BUCKET=','-e','BRONZE_TRIGGER=3 seconds')

function Wait-BronzeFile([string]$file) {
    $deadline = (Get-Date).AddMinutes(4)
    do {
        docker exec $name test -f "/lake/checkpoints/$name/$file"
        if ($LASTEXITCODE -eq 0) { return }
        if ((Get-Date) -gt $deadline) {
            docker logs --tail 30 $name
            throw "Timeout waiting for $file"
        }
        Start-Sleep -Milliseconds 500
    } while ($true)
}

docker compose exec -T ingestion python /tests/bronze_load.py $name
if ($LASTEXITCODE) { throw 'Producer failed' }
docker compose run -d --name $name @options bronze
if ($LASTEXITCODE) { throw 'Test container failed' }
try {
    Wait-BronzeFile 'commits/0'
    Wait-BronzeFile 'offsets/1'
    docker kill $name
    if ($LASTEXITCODE) { throw 'Crash injection failed' }
    docker start $name
    if ($LASTEXITCODE) { throw 'Restart failed' }
    Wait-BronzeFile 'commits/1'
    docker restart -t 10 $name
    if ($LASTEXITCODE) { throw 'Second restart failed' }
    Wait-BronzeFile 'commits/1'
    docker compose run --rm @options bronze audit 100000
    if ($LASTEXITCODE) { throw 'Bronze audit failed' }
} finally {
    docker rm -f $name
}

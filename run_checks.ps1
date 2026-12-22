# PowerShell 7. Run from a clean checkout or repeat against the same demo work directory.
param([switch]$Oracle,[switch]$Model,[switch]$Benchmark)
$ErrorActionPreference='Stop'
Set-Location $PSScriptRoot
function Assert-CommandSuccess {
    if ($LASTEXITCODE -ne 0) { throw "Integration command failed with exit code $LASTEXITCODE" }
}
if (!(Test-Path .venv)) {
    python -m venv .venv
    Assert-CommandSuccess
}
$env:Path="$PWD\.venv\Scripts;$env:Path"
python -m pip install -r requirements.txt
Assert-CommandSuccess
python -m pip download --only-binary=:all: --no-deps --platform manylinux_2_26_x86_64 --python-version 312 -d wheels duckdb==1.4.3
Assert-CommandSuccess
if (!(Test-Path .env)) {
    "WAREHOUSE_PASSWORD=$([guid]::NewGuid().ToString('N'))" | Set-Content -Encoding ascii .env
}
docker compose up -d --wait warehouse
Assert-CommandSuccess
docker compose build pipeline
Assert-CommandSuccess
docker compose run --rm --no-deps pipeline 'TEST_ENGINE=spark python -m unittest -v'
Assert-CommandSuccess
python verify_rollback.py
Assert-CommandSuccess
docker compose run --rm --no-deps pipeline 'python demo_fixture.py'
Assert-CommandSuccess
foreach ($attempt in 1,2) {
    docker compose run --rm --no-deps pipeline 'airflow db migrate && airflow dags test reconiq 2025-01-15'
    Assert-CommandSuccess
}
$root=$PWD.Path
$oldPassword=$env:WAREHOUSE_PASSWORD
Push-Location work\spark-demo
try {
    $env:WAREHOUSE_PASSWORD=(Get-Content "$root\.env" | Where-Object { $_.StartsWith('WAREHOUSE_PASSWORD=') }).Substring(19)
    foreach ($batch in 'spark100000','daily20250115') {
        python "$root\end_to_end.py" $batch
        Assert-CommandSuccess
    }
    if ($Model) {
        if (!$env:OLLAMA_MODEL) { throw 'Set OLLAMA_MODEL to a locally installed model' }
        python "$root\evaluate_model.py" spark100000
        Assert-CommandSuccess
    }
} finally {
    Pop-Location
    $env:WAREHOUSE_PASSWORD=$oldPassword
}
if ($Benchmark) {
    docker compose run --rm --no-deps pipeline 'cd "$(mktemp -d)" && python /opt/reconiq/benchmark.py 100000 && cp spark100000.json /opt/reconiq/work/ && python /opt/reconiq/benchmark.py 1000000 && cp spark1000000.json /opt/reconiq/work/'
    Assert-CommandSuccess
}
if ($Oracle) { & "$PSScriptRoot\test_oracle.ps1" }
Write-Output 'ReconIQ integration checks passed'

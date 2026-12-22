$ErrorActionPreference="Stop"
$env:APP_USER_PASSWORD=[guid]::NewGuid().ToString("N")
$container=docker run -d --rm --name reconiq-oracle-test -e ORACLE_RANDOM_PASSWORD=yes -e APP_USER=RECON -e APP_USER_PASSWORD gvenzl/oracle-free:23-slim-faststart
if ($LASTEXITCODE) { throw 'Could not start Oracle' }
try {
    $ready=$false
    for ($i=0;$i -lt 90;$i++) {
        docker exec $container healthcheck.sh 2>$null | Out-Null
        if ($LASTEXITCODE -eq 0) { $ready=$true;break }
        Start-Sleep -Seconds 4
    }
    if (!$ready) {throw 'Oracle healthcheck failed'}
    docker cp "$PSScriptRoot\..\sql\oracle.sql" "${container}:/tmp/recon.sql"
    $result=docker exec $container bash -c 'printf "whenever sqlerror exit failure\n@/tmp/recon.sql\nexit\n" | sqlplus -s "$APP_USER/$APP_USER_PASSWORD@localhost:1521/FREEPDB1"'
    $result
    if ($LASTEXITCODE -ne 0 -or ($result -join ' ') -notmatch 'successfully completed') { throw 'Oracle assertions failed' }
} finally {
    docker stop $container | Out-Null
    Remove-Item Env:APP_USER_PASSWORD
}

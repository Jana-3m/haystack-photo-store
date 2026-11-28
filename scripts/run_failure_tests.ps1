# Windows/PowerShell equivalent of run_failure_tests.sh
$ErrorActionPreference = "Stop"
Set-Location (Join-Path $PSScriptRoot "..")
$cfg = @{}
Get-Content haystack.env | ForEach-Object {
    if ($_ -match '^\s*([^#=\s]+)\s*=\s*(.*)$') { $cfg[$Matches[1]] = $Matches[2].Trim() }
}
docker compose up -d --build --wait
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
python haystack_check.py --base $cfg.BASE_URL --stores $cfg.STORE_CONTAINERS --cache $cfg.CACHE_CONTAINER --network $cfg.NETWORK --json result.json
exit $LASTEXITCODE

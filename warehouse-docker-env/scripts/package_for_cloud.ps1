param([switch]$Scale)

$ErrorActionPreference = 'Stop'

$envDir = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$rootDir = (Resolve-Path (Join-Path $envDir '..')).Path

& (Join-Path $PSScriptRoot 'stage_course_assets.ps1')

$distDir = Join-Path $envDir 'dist'
New-Item -ItemType Directory -Force -Path $distDir | Out-Null
$bundleName = if ($Scale) { 'warehouse-route1-scale-bundle.tar.gz' } else { 'warehouse-route1-bundle.tar.gz' }
$bundlePath = Join-Path $distDir $bundleName
if (Test-Path -LiteralPath $bundlePath) {
    Remove-Item -LiteralPath $bundlePath -Force
}

$tarArgs = @(
    '-C', $rootDir,
    '--exclude=*/.git',
    '--exclude=*/.git/*',
    '--exclude=*/target',
    '--exclude=*/target/*',
    '--exclude=*/.env',
    '--exclude=*/project.env',
    '--exclude=*/env.snapshot',
    '--exclude=*.pem',
    '--exclude=*.key',
    '--exclude=*.pfx',
    '--exclude=*.log',
    '--exclude=*.pyc',
    '--exclude=*/acceptance_*.tar.gz',
    '--exclude=warehouse-docker-env/dist',
    '--exclude=warehouse-docker-env/dist/*',
    '--exclude=warehouse-docker-env/data',
    '--exclude=warehouse-docker-env/data/*',
    '--exclude=warehouse-docker-env/runtime',
    '--exclude=warehouse-docker-env/runtime/*',
    '--exclude=warehouse-docker-env/logs',
    '--exclude=warehouse-docker-env/logs/*',
    '--exclude=*/__pycache__',
    '--exclude=*/__pycache__/*',
    '-czf', $bundlePath,
    'realtime-warehouse',
    'gmall-offline-data-warehouse',
    'warehouse-docker-env'
)

& tar.exe @tarArgs
if ($LASTEXITCODE -ne 0) {
    throw "tar.exe failed with exit code $LASTEXITCODE"
}

$sizeMb = [math]::Round((Get-Item -LiteralPath $bundlePath).Length / 1MB, 2)
Write-Output "Bundle created: $bundlePath ($sizeMb MB)"
Write-Output ""
Write-Output "Next commands once Aliyun ECS (alias 'aliyun-ecs' in ~/.ssh/config) is ready:"
Write-Output "  scp `"$bundlePath`" aliyun-ecs:/opt/"
Write-Output "  ssh aliyun-ecs `"mkdir -p /opt/warehouse && tar -xzf /opt/$bundleName -C /opt/warehouse && bash /opt/warehouse/warehouse-docker-env/scripts/cloud_bootstrap.sh`""

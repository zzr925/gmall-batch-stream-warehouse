$ErrorActionPreference = 'Stop'

$envDir = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$rootDir = (Resolve-Path (Join-Path $envDir '..')).Path

$courseCandidates = @()
if (-not [string]::IsNullOrWhiteSpace($env:COURSE_ROOT)) {
    $courseCandidates += $env:COURSE_ROOT
}
$courseCandidates += 'F:\01_课程学习'
$courseCandidates += 'E:\01_课程学习'

$courseRoot = $null
foreach ($candidate in $courseCandidates) {
    if (Test-Path -LiteralPath $candidate) {
        $courseRoot = $candidate
        break
    }
}
if ($null -eq $courseRoot) {
    throw "Course assets root not found. Checked: $($courseCandidates -join ', '). Set `$env:COURSE_ROOT and retry."
}
Write-Output "Using course assets root: $courseRoot"

$gmallSqlSrc = Join-Path $courseRoot '电商数仓6.0\资料\12.mock\gmall.sql'
$mockJarSrc = Join-Path $courseRoot '电商数仓6.0\资料\12.mock\gmall-remake-mock-2023-05-15-3.jar'
$dimSqlSrc = Join-Path $courseRoot '尚硅谷\已加速- 尚硅谷大数据项目之Flink电商实时数仓5.0\2.资料\2.资料\table_process_dim维度初始配置.sql'
$dwdSqlSrc = Join-Path $courseRoot '尚硅谷\已加速- 尚硅谷大数据项目之Flink电商实时数仓5.0\2.资料\2.资料\table_process_dwd事实初始配置.sql'
$reportDdlSrc = Join-Path $rootDir 'gmall-offline-data-warehouse\sql\mysql\gmall_report_ddl.sql'

foreach ($src in @($gmallSqlSrc, $mockJarSrc, $dimSqlSrc, $dwdSqlSrc, $reportDdlSrc)) {
    if (-not (Test-Path -LiteralPath $src)) {
        throw "Required source asset not found: $src"
    }
}

$initDir = Join-Path $envDir 'config\mysql\init'
$mockDir = Join-Path $envDir 'assets\mock'
New-Item -ItemType Directory -Force -Path $initDir, $mockDir | Out-Null

$utf8NoBom = New-Object System.Text.UTF8Encoding($false)

function Write-StagedSql {
    param(
        [string]$SourcePath,
        [string]$DestPath,
        [string]$HeaderSql
    )
    $body = [System.IO.File]::ReadAllText($SourcePath, [System.Text.Encoding]::UTF8)
    $normalized = ($HeaderSql + $body).Replace("`r`n", "`n").Replace("`r", "`n")
    [System.IO.File]::WriteAllText($DestPath, $normalized, $utf8NoBom)
    Write-Output "Staged SQL: $DestPath"
}

Write-StagedSql -SourcePath $gmallSqlSrc -DestPath (Join-Path $initDir '02_gmall_seed.sql') `
    -HeaderSql "CREATE DATABASE IF NOT EXISTS gmall DEFAULT CHARACTER SET utf8mb4;`nUSE gmall;`nSET NAMES utf8mb4;`n"

Write-StagedSql -SourcePath $dimSqlSrc -DestPath (Join-Path $initDir '03_table_process_dim.sql') `
    -HeaderSql "CREATE DATABASE IF NOT EXISTS gmall_config DEFAULT CHARACTER SET utf8mb4;`nUSE gmall_config;`nSET NAMES utf8mb4;`n"

Write-StagedSql -SourcePath $dwdSqlSrc -DestPath (Join-Path $initDir '04_table_process_dwd.sql') `
    -HeaderSql "CREATE DATABASE IF NOT EXISTS gmall_config DEFAULT CHARACTER SET utf8mb4;`nUSE gmall_config;`nSET NAMES utf8mb4;`n"

Write-StagedSql -SourcePath $reportDdlSrc -DestPath (Join-Path $initDir '05_gmall_report_ddl.sql') `
    -HeaderSql "SET NAMES utf8mb4;`n"

$mockJarDst = Join-Path $mockDir 'gmall-remake-mock-2023-05-15-3.jar'
Copy-Item -LiteralPath $mockJarSrc -Destination $mockJarDst -Force
$sizeMb = [math]::Round((Get-Item -LiteralPath $mockJarDst).Length / 1MB, 2)
Write-Output "Staged Mock JAR: $mockJarDst ($sizeMb MB)"

# Windows 入口，由仓库根目录的 .cmd 双击调用；与 scripts/lab.sh 的 mod / cluster 等价。
# 用法：lab.ps1 <mod|cluster> <up|down|status|logs|backup|verify|upgrade>；lab.ps1 <mod|cluster> restore <备份目录或旧版 .sql>
# 换端口：先设环境变量 HTTP_PORT（集群的节点端口为 PORT0、PORT1、PORT2）
param([ValidateSet('mod', 'cluster')][string]$Mode = 'mod',
      [ValidateSet('up', 'down', 'status', 'logs', 'backup', 'verify', 'upgrade', 'restore')][string]$Action = 'up',
      [string]$File = '')
$ErrorActionPreference = 'Stop'
[Console]::OutputEncoding = [Text.Encoding]::UTF8
Set-Location (Join-Path $PSScriptRoot '../..')
function Fail($text) { Write-Host $text -ForegroundColor Red; exit 1 }
function Native { # 运行外部命令；失败时停下，不静默继续
  $cmd, $rest = $args; & $cmd @rest
  if ($LASTEXITCODE -ne 0) { Fail "命令失败（$LASTEXITCODE）：$cmd $($rest -join ' ')" }
}
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) { Fail '没有找到 Docker。请先安装并启动 Docker Desktop：https://www.docker.com/products/docker-desktop/' }
$ErrorActionPreference = 'Continue'; docker info *> $null; $running = $LASTEXITCODE -eq 0; $ErrorActionPreference = 'Stop'
if (-not $running) { Fail 'Docker 没有运行。请打开 Docker Desktop，等它显示 Running 后再双击。' }

$project = if ($env:PROJECT) { $env:PROJECT } else { "tinode-lab-$Mode" }
if (-not $env:IMAGE) { $env:IMAGE = 'tinode-lab:mod' }
$composeFile = 'deploy/compose.yml'; $port = '6060'
if ($Mode -eq 'cluster') { $composeFile = 'deploy/compose.cluster.yml'; $port = '6080'
  foreach ($n in 0..2) { if (-not [Environment]::GetEnvironmentVariable("PORT$n")) { Set-Item "env:PORT$n" "$(6081 + $n)" } } }
if ($env:HTTP_PORT) { $port = $env:HTTP_PORT }
$userPort = $env:HTTP_PORT; $env:HTTP_PORT = $port
$compose = @('compose', '-p', $project, '-f', $composeFile)

function Invoke-Snapshot([string]$Operation, [string]$Path) {
  if (-not $Path -or -not (Test-Path -LiteralPath $Path)) { Fail "找不到备份 $Path" }
  $item = Get-Item -LiteralPath $Path
  $target = '/backup'; $access = ':ro'; $legacy = @()
  if (-not $item.PSIsContainer) {
    if ($item.Extension -ne '.sql' -or (Test-Path (Join-Path $item.DirectoryName 'SHA256SUMS'))) {
      Fail '请指定备份目录或旧版 .sql 文件'
    }
    $target = '/backup/legacy.sql'; $legacy = @('legacy.sql')
  }
  if ($Operation -in 'backup','preserve') { $access = '' }
  $mount = "$($item.FullName):$target$access"
  Native docker @compose -f deploy/compose.backup.yml run --rm --no-deps -T -v $mount db $Operation @legacy
}
function Backup([string]$Operation = 'backup') {
  $out = ".run/backup-$Mode-$(Get-Date -Format yyyyMMdd-HHmmss)-$([guid]::NewGuid().ToString('N'))"
  New-Item -ItemType Directory -Force .run | Out-Null
  New-Item -ItemType Directory $out | Out-Null
  Native docker @compose down
  Native docker @compose up -d --wait db
  Invoke-Snapshot $Operation $out
  if ((Get-Content -LiteralPath "$out/version") -eq 'partial') {
    Write-Host "已另存中断现场 $out"
  } else {
    Write-Host "已备份 $out"
  }
}
function Restore {
  Invoke-Snapshot verify $File
  Backup preserve
  Invoke-Snapshot restore $File
  Write-Host "已恢复 $File。请启动与该备份相同版本的程序。"
}
function Up {
  $stamp = Get-Date -Format yyyyMMddHHmmss; $id = "im-src-$stamp" # 网页缓存按构建号更新，所以每次都要不同
  if ((Get-Command git -ErrorAction SilentlyContinue) -and (Test-Path .git)) { $id = 'im-' + (git describe --always --dirty --exclude '*'); if ($id -like '*-dirty') { $id += "-$stamp" } }
  Write-Host "从源码构建 $($env:IMAGE)（$id）。首次约需几分钟……"
  Native docker build -f deploy/Dockerfile --build-arg "BUILD_ID=$id" -t $env:IMAGE .
  & docker @compose up -d --remove-orphans
  if ($LASTEXITCODE -ne 0) {
    & docker @compose logs --tail 5 init
    Fail "启动失败。若上面提示 Wrong DB version，请运行：powershell -ExecutionPolicy Bypass -File scripts\windows\lab.ps1 $Mode upgrade"
  }
  $got = ''
  foreach ($n in 1..60) {
    try { $got = "$((Invoke-WebRequest -UseBasicParsing -TimeoutSec 3 "http://127.0.0.1:$port/build-id.txt").Content)".Trim(); break } catch { Start-Sleep 1 }
  }
  if ($Mode -eq 'cluster') { Start-Sleep 2 } # 各节点互相确认满一个租约期后才开始服务
  if (-not $got) { & docker @compose logs --tail 40; Fail '启动失败，日志见上。' }
  if ($got -ne $id) { Fail "版本不符：期望 $id，实际 $got" }
  Write-Host "已就绪 http://localhost:$port  版本 $got" -ForegroundColor Green
  Write-Host '演示账号 alice/alice123  bob/bob123  carol/carol123'
}
# 不把端口留在当前窗口里：下一次可能启动另一个模式。
try {
switch ($Action) {
  'up' { Up; if (-not $env:NO_BROWSER) { Start-Process "http://localhost:$port" } }
  'down' { Native docker @compose down; Write-Host '已停止，聊天记录仍保留。' }
  'status' { Native docker @compose ps }
  'logs' { Native docker @compose logs --tail 100 }
  'backup' {
    Backup
    Write-Host "聊天已停止。运行 powershell -ExecutionPolicy Bypass -File scripts\windows\lab.ps1 $Mode up 启动聊天。"
  }
  'verify' { Invoke-Snapshot verify $File; Write-Host "校验通过 $File" }
  'restore' { Restore }
  'upgrade' { Backup; $env:INIT_FLAGS = '--upgrade'; Up }
}
} finally { $env:HTTP_PORT = $userPort }

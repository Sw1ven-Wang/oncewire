# Windows 入口，由仓库根目录的 .cmd 双击调用；与 scripts/lab.sh 的 mod / cluster 等价。
# 用法：lab.ps1 <mod|cluster> <up|down|status|logs|backup|upgrade>
param([ValidateSet('mod', 'cluster')][string]$Mode = 'mod',
      [ValidateSet('up', 'down', 'status', 'logs', 'backup', 'upgrade')][string]$Action = 'up')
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

$project = "tinode-lab-$Mode"; $env:IMAGE = 'tinode-lab:mod'; $file = 'deploy/compose.yml'; $port = '6060'
if ($Mode -eq 'cluster') { $file = 'deploy/compose.cluster.yml'; $port = '6080'; $env:PORT0 = '6081'; $env:PORT1 = '6082'; $env:PORT2 = '6083' }
$env:HTTP_PORT = $port
$compose = @('compose', '-p', $project, '-f', $file)

function Backup {
  New-Item -ItemType Directory -Force .run | Out-Null
  $out = ".run/backup-$Mode-$(Get-Date -Format yyyyMMdd-HHmmss).sql"
  Native docker @compose up -d --wait db
  # 在容器内写文件再复制出来：PowerShell 的重定向会改变编码。
  Native docker @compose exec -T db sh -c 'mysqldump -uroot -ptinode-local --single-transaction --databases tinode >/tmp/backup.sql 2>/dev/null && tail -1 /tmp/backup.sql | grep -q Dump.completed'
  Native docker @compose cp db:/tmp/backup.sql $out
  Write-Host "已备份 $out"
}
function Up {
  $id = 'im-src'
  if ((Get-Command git -ErrorAction SilentlyContinue) -and (Test-Path .git)) { $id = 'im-' + (git describe --always --dirty --exclude '*') }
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
  if (-not $got) { & docker @compose logs --tail 40; Fail '启动失败，日志见上。' }
  if ($got -ne $id) { Fail "版本不符：期望 $id，实际 $got" }
  Write-Host "已就绪 http://localhost:$port  版本 $got" -ForegroundColor Green
  Write-Host '演示账号 alice/alice123  bob/bob123  carol/carol123'
}
switch ($Action) {
  'up' { Up; if (-not $env:NO_BROWSER) { Start-Process "http://localhost:$port" } }
  'down' { Native docker @compose down; Write-Host '已停止，聊天记录仍保留。' }
  'status' { Native docker @compose ps }
  'logs' { Native docker @compose logs --tail 100 }
  'backup' { Backup }
  'upgrade' { Native docker @compose down; Backup; $env:INIT_FLAGS = '--upgrade'; Up }
}

# =========================
# autoscale.ps1  (Windows PowerShell)
# =========================

# ---- 基础配置 ----
$QueueUrl      = "http://localstack:4566/000000000000/iot-ac-queue"
$EndpointUrl   = "http://localstack:4566"
$Region        = "us-east-1"

$DockerNetwork = "iotnet"
$EnvFile       = ".env"
$WorkerImage   = "iot-worker:latest"
$BaseName      = "worker"           # 基础实例容器名：worker
$MaxWorkers    = 2                  # 最多 2 个（worker + worker-2）

# 阈值与节流
$SampleSec                 = 1      # 采样周期 1 秒
$BacklogHigh               = 3      # >=3 触发扩容
$BacklogLow                = 0      # <=0 触发缩容
$UpConsecutiveNeeded       = 2      # 连续 2 次满足就扩
$DownConsecutiveNeeded     = 4      # 连续 4 次满足就缩
$CoolDownSec               = 30     # 扩/缩后冷静期秒数

# ---- 工具函数 ----
function Get-QueueStats {
  $args = @(
    "run","--rm","--network",$DockerNetwork,
    "-e","AWS_ACCESS_KEY_ID=test",
    "-e","AWS_SECRET_ACCESS_KEY=test",
    "-e","AWS_DEFAULT_REGION=$Region",
    "amazon/aws-cli","sqs","get-queue-attributes",
    "--queue-url",$QueueUrl,
    "--attribute-names","ApproximateNumberOfMessages","ApproximateNumberOfMessagesNotVisible",
    "--endpoint-url",$EndpointUrl,"--region",$Region
  )
  $json = & docker @args 2>$null | Out-String
  if (-not $json) { return @{ visible=0; notvisible=0; backlog=0 } }
  try {
    $obj = $json | ConvertFrom-Json
    [int]$vis   = $obj.Attributes.ApproximateNumberOfMessages
    [int]$not   = $obj.Attributes.ApproximateNumberOfMessagesNotVisible
    return @{ visible=$vis; notvisible=$not; backlog=($vis + $not) }
  } catch {
    return @{ visible=0; notvisible=0; backlog=0 }
  }
}

function RunningWorkers {
  $names = & docker ps --format '{{.Names}}' 2>$null
  if (-not $names) { return 0 }
  $cnt = 0
  foreach ($n in $names) {
    if ($n -eq $BaseName -or $n -like "$BaseName-*") { $cnt++ }
  }
  return $cnt
}

function Start-Worker2 {
  # 避免重复启动
  $exists = & docker ps -a --format '{{.Names}}' | Where-Object { $_ -eq "$BaseName-2" }
  if ($exists) {
    # 若存在但已退出，则仅启动
    & docker start "$BaseName-2" | Out-Null
    Write-Host "[$(Get-Date -Format HH:mm:ss)] started existing $BaseName-2"
    return
  }
  # 用参数数组调用 docker，避免“unknown command”问题
  $args = @(
    "run","-d",
    "--name","$BaseName-2",
    "--network",$DockerNetwork,
    "--env-file",$EnvFile,
    "-e","WORKER_ID=$BaseName-2",
    $WorkerImage
  )
  & docker @args | Out-Null
  Write-Host "[$(Get-Date -Format HH:mm:ss)] started $BaseName-2"
}

function Stop-Worker2 {
  & docker rm -f "$BaseName-2" 2>$null | Out-Null
  Write-Host "[$(Get-Date -Format HH:mm:ss)] stopped $BaseName-2"
}

# ---- 主循环 ----
$upOK   = 0
$downOK = 0
$lastScaleAt = (Get-Date).AddSeconds(-$CoolDownSec)

Write-Host "autoscale running... queue=$QueueUrl  image=$WorkerImage  cooldown=${CoolDownSec}s"
while ($true) {
  $now = Get-Date
  $coolLeft = [int]([Math]::Max(0, ($CoolDownSec - ($now - $lastScaleAt).TotalSeconds)))

  $stats = Get-QueueStats
  $curr = RunningWorkers
  $backlog = $stats.backlog
  $vis     = $stats.visible
  $notvis  = $stats.notvisible

  Write-Host ("[{0}] backlog={1} (vis={2}, notvis={3}) | curr={4} | cooldown={5}s" -f ($now.ToString("HH:mm:ss")), $backlog, $vis, $notvis, $curr, $coolLeft)

  $desired = $curr

  if ($coolLeft -eq 0) {
    if ($backlog -ge $BacklogHigh -and $curr -lt $MaxWorkers) {
      $upOK++
      $downOK = 0
      if ($upOK -ge $UpConsecutiveNeeded) {
        Write-Host ("scale up: starting {0}-2" -f $BaseName)
        Start-Worker2
        $desired = 2
        $upOK = 0
        $lastScaleAt = Get-Date
      }
    }
    elseif ($backlog -le $BacklogLow -and $curr -gt 1) {
      $downOK++
      $upOK = 0
      if ($downOK -ge $DownConsecutiveNeeded) {
        Write-Host "scale down: stopping worker-2"
        Stop-Worker2
        $desired = 1
        $downOK = 0
        $lastScaleAt = Get-Date
      }
    }
    else {
      $upOK = 0; $downOK = 0
    }
  }

  Start-Sleep -Seconds $SampleSec
}




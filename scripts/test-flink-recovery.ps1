param([ValidateSet('TaskManager', 'Recreate', 'Both')][string]$Scenario = 'Both')

$ErrorActionPreference = 'Stop'
$flink = 'http://127.0.0.1:8281'
$names = @('orbit-prices', 'orbit-activity')

function Invoke-OrbitCompose([string[]]$ComposeArgs) {
    docker compose @ComposeArgs
    if ($LASTEXITCODE -ne 0) {
        throw "Docker Compose exited with code $LASTEXITCODE"
    }
}

function Wait-OrbitState([scriptblock]$Check, [string]$Description) {
    $deadline = (Get-Date).AddSeconds(200)
    while ((Get-Date) -lt $deadline) {
        try {
            $state = & $Check
            if ($state) { return $state }
        } catch {
            Write-Verbose $_.Exception.Message
        }
        Start-Sleep -Seconds 3
    }
    throw "Timed out waiting for $Description. Inspect docker compose logs --tail 100 sql jobmanager taskmanager"
}

function Get-OrbitState {
    $overview = Invoke-RestMethod "$flink/jobs/overview" -TimeoutSec 4
    $state = @{}
    foreach ($name in $names) {
        $job = @($overview.jobs | Where-Object { $_.name -eq $name -and $_.state -eq 'RUNNING' })
        if ($job.Count -ne 1) { return }
        $id = $job[0].jid
        $checkpoints = Invoke-RestMethod "$flink/jobs/$id/checkpoints" -TimeoutSec 4
        if ($checkpoints.latest.completed.external_path -notlike 'file:*opt/flink/recovery/checkpoints/*') {
            return
        }
        $state[$name] = [pscustomobject]@{
            JobId = $id
            Restores = $checkpoints.counts.restored
            RestoredPath = $checkpoints.latest.restored.external_path
            Checkpoint = $checkpoints.latest.completed.external_path
        }
    }
    return $state
}

function Test-OrbitOutput {
    # The probe uses a dedicated lane excluded from the dashboard and sentiment totals.
    $python = @'
import json
import time
import uuid
from confluent_kafka import Consumer, Producer, TopicPartition

broker = "redpanda:9092"
event_id = "recovery-test-" + uuid.uuid4().hex
probe_time = time.time_ns() // 1_000_000
token = str(uuid.uuid4())
topics = ["binance-processed", "orbit-details"]
consumer = Consumer({
    "bootstrap.servers": broker, "group.id": "recovery-test-" + token,
    "enable.auto.commit": False
})
positions = []
for topic in topics:
    partition = TopicPartition(topic, 0)
    _, partition.offset = consumer.get_watermark_offsets(partition, timeout=10)
    print(topic, "initial end offset", partition.offset, flush=True)
    positions.append(partition)
consumer.assign(positions)
producer = Producer({"bootstrap.servers": broker})
probe = dict(event_id=event_id, uid=event_id, lane="RECOVERY_TEST", origin="local-check",
             coin="BTC", posted=probe_time, received=probe_time, processed=probe_time,
             body="Flink recovery probe", category="Probe", history=False)
errors = []
producer.produce("orbit-events", key=event_id, value=json.dumps(probe),
                 on_delivery=lambda error, _: errors.append(error) if error else None)
if producer.flush(15) or errors:
    raise SystemExit("Could not publish recovery probe")
pending = set(topics)
deadline = time.monotonic() + 50
try:
    while pending and time.monotonic() < deadline:
        msg = consumer.poll(1)
        if msg is None or msg.error() or msg.topic() not in pending:
            continue
        row = json.loads(msg.value())
        if msg.topic() == "orbit-details" and row["event_id"] != event_id:
            continue
        if msg.topic() == "binance-processed" and (
            row["observed_ms"] < probe_time or row["bucket"] != 60
        ):
            continue
        pending.remove(msg.topic())
        print(msg.topic(), "verified new record at offset", msg.offset(), flush=True)
    if pending:
        raise SystemExit("No fresh output: " + ", ".join(sorted(pending)))
finally:
    consumer.close()
'@
    $python | docker compose exec -T producer python -
    if ($LASTEXITCODE -ne 0) { throw 'Could not verify fresh Flink outputs' }
    Invoke-RestMethod 'http://127.0.0.1:8503/_stcore/health' -TimeoutSec 5
}

Push-Location (Split-Path -Parent $PSScriptRoot)
try {
    $before = Wait-OrbitState ${function:Get-OrbitState} 'both persisted checkpoints'
    $tests = if ($Scenario -eq 'Both') { @('TaskManager', 'Recreate') } else { @($Scenario) }
    foreach ($test in $tests) {
        Write-Host "Testing $test"
        $expected = @{}
        if ($test -eq 'TaskManager') {
            Invoke-OrbitCompose @('restart', 'taskmanager')
        } else {
            Invoke-OrbitCompose @('stop', 'sql')
            foreach ($name in $names) {
                $output = Invoke-OrbitCompose @('exec', '-T', 'jobmanager', 'cat', "/opt/flink/recovery/refs/$name")
                $expected[$name] = ($output -join '').Trim()
                if (-not $expected[$name]) { throw "Missing recovery path for $name" }
            }
            Invoke-OrbitCompose @('up', '-d', '--no-deps', '--force-recreate', 'jobmanager', 'taskmanager', 'sql')
        }
        $after = Wait-OrbitState {
            $current = Get-OrbitState
            if (-not $current) { return }
            foreach ($name in $names) {
                if ($test -eq 'TaskManager') {
                    if ($current[$name].JobId -ne $before[$name].JobId -or
                        $current[$name].Restores -le $before[$name].Restores) { return }
                } else {
                    if ($current[$name].JobId -eq $before[$name].JobId -or
                        $current[$name].RestoredPath -ne $expected[$name]) { return }
                }
            }
            $current
        } "checkpoint recovery for both jobs after $test"

        foreach ($name in $names) {
            Write-Host "$name restored $($after[$name].RestoredPath) (job $($after[$name].JobId))"
        }
        Test-OrbitOutput
        $before = $after
        Write-Host "PASS $test"
    }
} finally {
    Pop-Location
}

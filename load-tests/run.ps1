# Load tests in a throwaway Compose project: start, seed, warm up, measure, check, report, remove.
# Examples: ./load-tests/run.ps1 -Test Smoke      ./load-tests/run.ps1 -Test Steady -Rates 1,1.5,2
param(
    [Parameter(Mandatory)][ValidateSet('Smoke', 'Browse', 'Limit', 'Steady', 'Mixed', 'Crash', 'Overload', 'Greedy', 'SameSeats')][string]$Test,
    # Purchases per second (visits per second for Browse), one stage or run each. Defaults depend on the test.
    [ValidateRange(0.1, 2000)][double[]]$Rates,
    [int]$StageSeconds,
    [int]$WarmupSeconds,
    [int]$Rounds,
    # Mixed only: browsing visits per second alongside the purchases.
    [double]$BrowseRate = 50,
    # Greedy only: holds per second that one account asks for while others buy.
    [ValidateRange(1, 500)][int]$GreedyRate = 50,
    # Limits on new holds, at Compose's default values. Off unless asked for, so older results stay comparable.
    [switch]$RateLimit,
    [int]$SeatsPerEvent = 200,
    # 0 means enough events for every planned purchase.
    [int]$Events = 0,
    [int]$Accounts = 200,
    # Payments settled at once, and the fake provider's delay per call (a payment makes two calls).
    [ValidateRange(1, 50)][int]$Workers = 5,
    [ValidateRange(0, 1500)][int]$ProviderDelayMs = 0,
    # Copies of Booking behind the load balancer.
    [ValidateRange(1, 3)][int]$Copies = 2,
    # Where the load generator runs. Host (Windows, from .cache/tools/k6.exe or PATH) leaves Docker's memory to the
    # system under test; Docker reproduces the runs made before 22 December 2026.
    [ValidateSet('Host', 'Docker')][string]$K6 = 'Host',
    # The most customers in progress at once in one stage.
    [int]$MaxCustomers = 1500,
    [string]$ProjectName = 'ticket-booking-load',
    # Leave the stack running afterwards, to look at it.
    [switch]$Keep
)
$ErrorActionPreference = 'Stop'
$root = Split-Path $PSScriptRoot -Parent
Set-Location $root

# --- Safety: only ever touch a project that this script created ---
if ($ProjectName -notmatch '^ticket-booking-load(-[a-z0-9]+)?$') {
    throw "Refusing project '$ProjectName': load tests run only in projects named ticket-booking-load..."
}
$leftover = @(docker ps -aq --filter "label=com.docker.compose.project=$ProjectName") +
    @(docker volume ls -q --filter "label=com.docker.compose.project=$ProjectName")
if ($LASTEXITCODE -ne 0) { throw 'Docker is not running' }
if ($leftover) { throw "Project $ProjectName already exists. Remove it first: docker compose -p $ProjectName down --volumes" }
$k6Program = $null
if ($K6 -eq 'Host') {
    $k6Program = (Test-Path .cache/tools/k6.exe) ? (Resolve-Path .cache/tools/k6.exe).Path : (Get-Command k6 -ErrorAction SilentlyContinue).Source
    if (-not $k6Program) { throw 'k6 not found: put k6.exe in .cache/tools or on PATH, or use -K6 Docker' }
}
$busy = @(docker ps --format '{{.Names}}')
if ($busy) { throw "Other containers are running and would distort the results: $($busy -join ', ')" }

# Credentials come from .env.example, never .env; ports move so nothing meets the normal stack.
$ports = @{ APP_PORT = 18080; SIMULATOR_PORT = 18081; PAYMENT_PORT = 18082; INVENTORY_PORT = 18083; REPORTING_PORT = 18084
    POSTGRES_PORT = 15432; PAYMENT_DB_PORT = 15433; INVENTORY_DB_PORT = 15434; REPORTING_DB_PORT = 15435; KAFKA_PORT = 19092 }
$settings = @{ OTEL_EXPORT_ENABLED = 'false' }
foreach ($line in Get-Content .env.example) { if ($line -match '^([A-Z_]+)=(.*)$') { $settings[$Matches[1]] = $Matches[2] } }
foreach ($name in $ports.Keys) { $settings[$name] = "$($ports[$name])" }
$settings.PAYMENT_WORKERS = "$Workers"
$settings.BOOKING_COPIES = "$Copies"
$settings.RATE_LIMIT_ENABLED = "$RateLimit".ToLower()
$settings.K6_NO_USAGE_REPORT = 'true'
$settings.SIMULATOR_RESPONSE_DELAY_MS = "$ProviderDelayMs"
$saved = @{}
foreach ($name in $settings.Keys) {
    $saved[$name] = [Environment]::GetEnvironmentVariable($name)
    Set-Item "env:$name" $settings[$name]
}

$compose = @('compose', '--env-file', '.env.example', '-p', $ProjectName, '-f', 'compose.yml', '-f', 'load-tests/compose.yml',
    '--profile', 'app', '--profile', 'load', '--profile', 'observability')
$databases = [ordered]@{ booking = 'postgres'; inventory = 'inventory-db'; payment = 'payment-db'; reporting = 'reporting-db'; simulator = 'simulator-db' }
$names = @{ booking = 'ticket_booking'; inventory = 'inventory'; payment = 'payment'; reporting = 'reporting'; simulator = 'simulator' }

function Invoke-Compose { docker @compose @args; if ($LASTEXITCODE -ne 0) { throw "docker compose $($args[0]) failed" } }
function Invoke-Sql([string]$Service, [string]$Sql, [string]$Database = $names[$Service], [string[]]$Options = @()) {
    $out = $Sql | docker exec -i -e PGOPTIONS=--client-min-messages=warning $containers[$Service] psql -X -qAt -v ON_ERROR_STOP=1 @Options -U $names[$Service] -d $Database
    if ($LASTEXITCODE -ne 0) { throw "SQL failed in $Service" }
    $out
}
# Copies a query's rows from one service's database into a table of the report database.
function Copy-Rows([string]$Service, [string]$Query, [string]$Table) {
    $rows = docker exec $containers[$Service] psql -X -qAt -v ON_ERROR_STOP=1 -U $names[$Service] -d $names[$Service] -c "COPY ($Query) TO STDOUT"
    if ($LASTEXITCODE -ne 0) { throw "Could not read $Table from $Service" }
    if (-not $rows) { return }
    $rows | docker exec -i $containers.booking psql -X -q -v ON_ERROR_STOP=1 -U $names.booking -d loadreport -c "COPY $Table FROM STDIN"
    if ($LASTEXITCODE -ne 0) { throw "Could not load $Table from $Service" }
}
function Get-Metric([string]$Query, [double]$At) {
    $url = "http://localhost:9090/api/v1/query?time=$At&query=$([uri]::EscapeDataString($Query))"
    $answer = docker exec $containers.prometheus wget -qO- $url | ConvertFrom-Json
    $values = [ordered]@{}
    foreach ($row in $answer.data.result) { if ($row.value[1] -ne 'NaN') { $values[$row.metric.service] = [math]::Round([double]$row.value[1], 2) } }
    $values
}
function Get-SwapPages { $total = 0L; docker exec $containers.prometheus grep -E '^pswp(in|out) ' /proc/vmstat | ForEach-Object { $total += [long]($_ -split ' ')[1] }; $total }

# --- What each test runs: a list of runs, each a warm-up plus its stages ---
$defaults = @{
    Smoke  = @{ Rates = @(1); Stage = 60; Warmup = 15; Rounds = 1 }
    Browse = @{ Rates = @(25, 50, 100, 200, 400); Stage = 60; Warmup = 45; Rounds = 1 }
    Limit  = @{ Rates = @(2, 4, 6, 8, 10, 12); Stage = 60; Warmup = 60; Rounds = 1 }
    Steady = @{ Rates = @(8, 11); Stage = 180; Warmup = 45; Rounds = 3 }
    Mixed  = @{ Rates = @(1.2); Stage = 240; Warmup = 45; Rounds = 1 }
    # Kills one copy of Booking 30 s into the stage and starts it again 60 s later.
    Crash  = @{ Rates = @(4); Stage = 180; Warmup = 45; Rounds = 1 }
    # A normal minute, a rush twice as long, then normal again to see how fast it recovers.
    Overload  = @{ Rates = @(8, 30, 8); Stage = 60; Warmup = 45; Rounds = 1 }
    Greedy    = @{ Rates = @(4); Stage = 90; Warmup = 45; Rounds = 1 }
    # After a warm-up at this rate, every account asks for the same two seats at once.
    SameSeats = @{ Rates = @(4); Stage = 10; Warmup = 45; Rounds = 1 }
}[$Test]
if (-not $Rates) { $Rates = $defaults.Rates }
if (-not $StageSeconds) { $StageSeconds = $defaults.Stage }
if (-not $WarmupSeconds) { $WarmupSeconds = $defaults.Warmup }
if (-not $Rounds) { $Rounds = $defaults.Rounds }
$script = $Test -eq 'Browse' ? 'browse' : 'purchase'
$runs = @()
if ($Test -eq 'Crash' -and $Copies -lt 2) { throw 'The crash test needs at least two copies' }
if ($Test -eq 'Overload' -and $Rates.Count -ne 3) { throw 'The overload test needs three rates: before, rush, after' }
foreach ($round in 1..$Rounds) {
    if ($Test -eq 'Overload') {
        $runs += , @{ Name = "round$round"; Stages = @("warmup:$($Rates[0]):$WarmupSeconds", "before:$($Rates[0]):$StageSeconds", "rush:$($Rates[1]):$(2 * $StageSeconds)", "after:$($Rates[2]):$(2 * $StageSeconds)") }
    } elseif ($Test -eq 'SameSeats') {
        $runs += , @{ Name = "round$round"; Stages = @("warmup:$($Rates[0]):$WarmupSeconds", "together:$($Accounts / $StageSeconds):$StageSeconds") }
    } elseif ($Test -in 'Steady', 'Mixed', 'Crash', 'Greedy') {
        # One rate per run; rounds repeat the whole set, so a slow drift cannot favour one rate.
        foreach ($rate in $Rates) { $runs += , @{ Name = "rate$rate-round$round"; Stages = @("warmup:${rate}:$WarmupSeconds", "steady:${rate}:$StageSeconds") } }
    } else {
        $step = 0
        $runs += , @{ Name = "round$round"; Stages = @("warmup:$($Rates[0]):$WarmupSeconds") + @($Rates | ForEach-Object { $step++; "step${step}:${_}:$StageSeconds" }) }
    }
}
$planned = 0
foreach ($run in $runs) {
    $run.First = $planned
    if ($script -eq 'purchase') { foreach ($stage in $run.Stages) { $p = $stage -split ':'; $planned += [math]::Ceiling([double]$p[1] * [int]$p[2]) + 2 } }
}
if (-not $Events) { $Events = [math]::Max(50, [math]::Ceiling($planned * 2 * 1.1 / $SeatsPerEvent)) }
# The greedy customer's seats, or the seats everyone wants, are in the last event, where nobody else buys.
$buyerEvents = $Test -in 'Greedy', 'SameSeats' ? $Events - 1 : $Events

$stamp = Get-Date -Format 'yyyyMMdd-HHmmss'
$out = New-Item -ItemType Directory -Force ".cache/load-tests/$stamp-$($Test.ToLower())"
$reports = @()
try {
    Write-Output "[$(Get-Date -Format 'HH:mm:ss')] Starting $ProjectName ($Events events of $SeatsPerEvent seats, $planned purchases planned, $Copies copies of Booking, rate limits $($RateLimit ? 'on' : 'off'), $Workers payment workers, provider delay $ProviderDelayMs ms)..."
    Invoke-Compose --progress quiet --profile app up --build --detach --wait --wait-timeout 300 $($databases.Values) kafka redis simulator app gateway inventory payment reporting prometheus
    $containers = @{}
    foreach ($service in $databases.Keys) { $containers[$service] = docker @compose ps -q $databases[$service] }
    $containers.prometheus = docker @compose ps -q prometheus

    ./scripts/m4-cutover/inventory-cutover.ps1 -Mode Activate -Quiesced -BookingContainer $containers.booking -InventoryContainer $containers.inventory | Out-Null
    Invoke-Sql booking (Get-Content load-tests/seed.sql -Raw) -Options '-v', "events=$Events", '-v', "seats=$SeatsPerEvent", '-v', "accounts=$Accounts"
    foreach ($service in 'booking', 'inventory', 'payment') { Invoke-Sql $service 'CREATE EXTENSION pg_stat_statements' }
    Invoke-Sql booking 'CREATE DATABASE loadreport'
    foreach ($number in 1..$Events) {
        $id = '10000000-0000-0000-0000-{0:d12}' -f $number
        Invoke-RestMethod "http://127.0.0.1:$($ports.APP_PORT)/internal/v1/catalog/publications/$id" -Method Post -Headers @{ Authorization = "Bearer $env:CATALOG_OPERATOR_TOKEN" } | Out-Null
    }
    $until = (Get-Date).AddMinutes(5)
    while ([int](Invoke-Sql booking "SELECT count(*) FROM catalog.publication WHERE status = 'INVENTORY_READY'") -lt $Events) {
        if ((Get-Date) -gt $until) { throw 'Events were not published in time' }
        Start-Sleep 1
    }

    foreach ($run in $runs) {
        $folder = New-Item -ItemType Directory -Force (Join-Path $out $run.Name)
        $minutes = [math]::Ceiling(($run.Stages | ForEach-Object { [int]($_ -split ':')[2] } | Measure-Object -Sum).Sum / 60)
        Write-Output "[$(Get-Date -Format 'HH:mm:ss')] $($run.Name): $($run.Stages -join ', ') (about $minutes min plus draining)"
        $since = Invoke-Sql booking 'SELECT clock_timestamp()'
        foreach ($service in 'booking', 'inventory', 'payment') { Invoke-Sql $service 'SELECT pg_stat_statements_reset()' | Out-Null }
        $swapBefore = Get-SwapPages
        # docker stats takes about two seconds per sample, the same light load in every run.
        $sampler = Start-ThreadJob -ArgumentList $ProjectName, (Join-Path $folder 'containers.csv') {
            param($project, $file)
            while ($true) {
                $at = [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds() / 1000
                # Free memory on the laptop itself, which a load generator outside Docker also uses.
                "$at,$([math]::Round((Get-CimInstance Win32_OperatingSystem).FreePhysicalMemory / 1024))" | Add-Content ($file -replace 'containers.csv$', 'host-memory.csv')
                docker stats --no-stream --format '{{.Name}},{{.CPUPerc}},{{.MemUsage}}' | Where-Object { $_ -like "$project*" } |
                    ForEach-Object { "$at,$_" } | Add-Content $file
            }
        }
        $killer = $null
        if ($Test -eq 'Crash') {
            $victim = @(docker @compose ps -q app)[0]
            $killer = Start-ThreadJob -ArgumentList $victim, ($WarmupSeconds + 30), $folder {
                param($victim, $delay, $folder)
                # k6 logs its accounts in before the first customer arrives, so wait for the first purchase record.
                while (-not (Test-Path "$folder/purchases.jsonl") -or (Get-Item "$folder/purchases.jsonl").Length -eq 0) { Start-Sleep 1 }
                Start-Sleep $delay
                docker kill $victim | Out-Null; $killed = [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
                Start-Sleep 60
                docker start $victim | Out-Null
                $killed
            }
        }
        $results = $K6 -eq 'Host' ? $folder.FullName.Replace('\', '/') : "/results/$($out.Name)/$($run.Name)"
        $k6Args = @('-e', "SCRIPT=$script", '-e', "STAGES=$($run.Stages -join ',')", '-e', "EVENTS=$buyerEvents",
            '-e', "SEATS=$SeatsPerEvent", '-e', "ACCOUNTS=$Accounts", '-e', "FIRST_PURCHASE=$($run.First)", '-e', "MAX_VUS=$MaxCustomers",
            '-e', "RESULTS=$results")
        if ($Test -eq 'Greedy') { $k6Args += '-e', "GREEDY_RATE=$GreedyRate" }
        if ($Test -eq 'Mixed') { $k6Args += '-e', "BROWSE_STAGES=$(($run.Stages | ForEach-Object { $p = $_ -split ':'; "$($p[0]):${BrowseRate}:$($p[2])" }) -join ',')" }
        if ($K6 -eq 'Host') {
            & $k6Program run --quiet --log-format raw @k6Args -e "BASE_URL=http://127.0.0.1:$($ports.APP_PORT)" `
                --console-output "$results/purchases.jsonl" "load-tests/$script.js" *> (Join-Path $folder 'k6.log')
        } else {
            docker @compose --progress quiet run --rm --no-deps -T @k6Args k6 run --quiet --log-format raw --console-output "$results/purchases.jsonl" "/scripts/$script.js" *> (Join-Path $folder 'k6.log')
        }
        $k6Exit = $LASTEXITCODE
        $killedAt = $killer ? (Receive-Job $killer -Wait -AutoRemoveJob) : $null
        Stop-Job $sampler; Remove-Job $sampler -Force

        # --- Drain: every message sent and applied, every purchase settled (an unpaid hold may take five minutes) ---
        $draining = Get-Date
        do {
            $open = [ordered]@{
                outbox   = ('booking', 'inventory', 'payment' | ForEach-Object { [int](Invoke-Sql $_ 'SELECT count(*) FROM messaging.outbox WHERE published_at IS NULL') } | Measure-Object -Sum).Sum
                requests = [int](Invoke-Sql booking "SELECT count(*) FROM booking.inventory_operation WHERE outcome = 'PENDING'")
                checkouts = [int](Invoke-Sql booking "SELECT (SELECT count(*) FROM booking.checkout WHERE resolution = 'OPEN') + (SELECT count(*) FROM booking.payment_request WHERE phase <> 'DONE')")
                payments = [int](Invoke-Sql payment "SELECT count(*) FROM payment.attempt WHERE status IN ('PENDING', 'REFUND_PENDING')")
                reporting = [math]::Max(0, ('booking', 'payment' | ForEach-Object { [int](Invoke-Sql $_ "SELECT count(*) FROM messaging.outbox WHERE topic LIKE '%.facts.v1'") } | Measure-Object -Sum).Sum -
                    [int](Invoke-Sql reporting 'SELECT sum(applied_count + duplicate_count + stale_count) FROM reporting.source_status'))
            }
            $left = ($open.Values | Measure-Object -Sum).Sum
            if ($left -gt 0) { Start-Sleep 2 }
        } while ($left -gt 0 -and (Get-Date) -lt $draining.AddMinutes(8))
        $drainSeconds = [math]::Round(((Get-Date) - $draining).TotalSeconds)
        $swapped = (Get-SwapPages) - $swapBefore

        # --- Is the run trustworthy? ---
        $problems = [Collections.Generic.List[string]]::new()
        $summary = (Test-Path "$folder/k6-summary.json") ? (Get-Content "$folder/k6-summary.json" -Raw | ConvertFrom-Json -AsHashtable) : $null
        if (-not $summary -or $k6Exit -ne 0) { $problems.Add("k6 failed with exit code $k6Exit; see k6.log") }
        $dropped = $summary.dropped_iterations ? [int]$summary.dropped_iterations.values.count : 0
        if ($dropped) { $problems.Add("k6 could not keep up: $dropped customers never arrived") }
        if ($left) { $problems.Add("unfinished work after draining: $(($open.GetEnumerator() | ForEach-Object { "$($_.Key)=$($_.Value)" }) -join ' ')") }
        $oversold = [int](Invoke-Sql inventory 'SELECT count(*) FROM (SELECT 1 FROM inventory.purchase_seat GROUP BY occurrence_id, seat_id HAVING count(*) > 1) d')
        $doubleCharge = [int](Invoke-Sql payment "SELECT count(*) FROM (SELECT 1 FROM payment.attempt WHERE status IN ('SUCCEEDED', 'REFUND_PENDING', 'REFUNDED') GROUP BY checkout_id HAVING count(*) > 1) d")
        $doubleRefund = [int](Invoke-Sql payment 'SELECT count(*) FROM (SELECT 1 FROM payment.refund r JOIN payment.attempt a ON a.id = r.payment_id GROUP BY a.checkout_id HAVING count(*) > 1) d')
        $captured = Invoke-Sql payment "SELECT count(*) FROM payment.attempt WHERE status IN ('SUCCEEDED', 'REFUND_PENDING', 'REFUNDED')"
        $charged = Invoke-Sql simulator "SELECT count(*) FROM simulator.payment WHERE status IN ('SUCCEEDED', 'REFUNDED')"
        if ($oversold) { $problems.Add("$oversold seats sold twice") }
        if ($doubleCharge -or $doubleRefund -or $captured -ne $charged) { $problems.Add("payments do not match: $doubleCharge double charges, $doubleRefund double refunds, $captured captured, $charged charged by the provider") }
        $quarantined = ('booking', 'inventory', 'payment', 'reporting' | ForEach-Object { [int](Invoke-Sql $_ 'SELECT count(*) FROM messaging.quarantine WHERE resolved_at IS NULL') } | Measure-Object -Sum).Sum
        docker @compose logs --no-color app 2>&1 | Select-String 'OptionalRedis' | Set-Content "$folder/redis-problems.log"
        if ($quarantined) { $problems.Add("$quarantined messages in quarantine") }

        # --- Numbers ---
        $stages = @()
        $greedy = [ordered]@{}
        if ($script -eq 'purchase' -and (Test-Path "$folder/purchases.jsonl")) {
            Invoke-Sql booking -Database loadreport @'
DROP TABLE IF EXISTS stage, purchase, message, receipt, payment, provider_call;
CREATE TABLE stage(ordinal int, name text, rate numeric, seconds int);
CREATE TABLE purchase(data jsonb);
CREATE TABLE message(service text, id uuid, topic text, created_at timestamptz, published_at timestamptz);
CREATE TABLE receipt(service text, message_id uuid, processed_at timestamptz);
CREATE TABLE payment(id uuid, created_at timestamptz);
CREATE TABLE provider_call(id uuid, called_at timestamptz);
'@
            $ordinal = 0
            Invoke-Sql booking -Database loadreport ($run.Stages | ForEach-Object { $p = $_ -split ':'; $ordinal++; "INSERT INTO stage VALUES ($ordinal, '$($p[0])', $($p[1]), $($p[2]));" } | Out-String)
            Get-Content "$folder/purchases.jsonl" | docker exec -i $containers.booking psql -X -q -v ON_ERROR_STOP=1 -U $names.booking -d loadreport -c "COPY purchase FROM STDIN WITH (FORMAT csv, DELIMITER E'\x01', QUOTE E'\x02')"
            if ($LASTEXITCODE -ne 0) { throw 'Could not load the purchase records' }
            foreach ($service in 'booking', 'inventory', 'payment') { Copy-Rows $service "SELECT '$service', id, topic, created_at, published_at FROM messaging.outbox WHERE created_at >= '$since'" message }
            foreach ($service in 'booking', 'inventory', 'payment') { Copy-Rows $service "SELECT '$service', message_id, processed_at FROM messaging.receipt WHERE processed_at >= '$since'" receipt }
            Copy-Rows payment "SELECT id, created_at FROM payment.attempt WHERE created_at >= '$since'" payment
            Copy-Rows simulator "SELECT id, created_at FROM simulator.payment WHERE created_at >= '$since'" provider_call
            $stages = @((Invoke-Sql booking -Database loadreport (Get-Content load-tests/report.sql -Raw)) -join "`n" | ConvertFrom-Json -AsHashtable)
            $noSeats = @(Get-Content "$folder/purchases.jsonl" | Select-String -SimpleMatch 'NO_SEATS_LEFT').Count
            if ($Test -eq 'SameSeats') {
                $winners = [int](Invoke-Sql inventory "SELECT count(DISTINCT booking_id) FROM inventory.purchase_seat WHERE occurrence_id = '10000000-0000-0000-0000-$('{0:d12}' -f $Events)'")
                if ($winners -ne 1) { $problems.Add("$winners customers got the seats that everyone wanted, not one") }
            }
            Get-Content "$folder/purchases.jsonl" | ConvertFrom-Json | Where-Object stage -eq 'greedy' | Group-Object outcome | ForEach-Object { $greedy[$_.Name] = $_.Count }
            if ($noSeats) { $problems.Add("seats ran out for $noSeats customers") }
        }
        $cores = [int](docker info --format '{{.NCPU}}')
        $samples = @(Import-Csv "$folder/containers.csv" -Header at, name, cpu, memory)
        foreach ($stage in $stages) {
            $from = [double]$stage.began; $to = $from + $stage.seconds
            $inside = $samples | Where-Object { [double]$_.at -ge $from -and [double]$_.at -lt $to }
            $stage.cpu_percent_of_one_core = [ordered]@{}
            # Copies of one service are added together.
            $inside | Group-Object { $_.name -replace "^$ProjectName-" -replace '-run-.*|-\d+$' } | Sort-Object Name | ForEach-Object {
                $perCopy = $_.Group | Group-Object name | ForEach-Object { ($_.Group | ForEach-Object { [double]$_.cpu.TrimEnd('%') } | Measure-Object -Average).Average }
                $stage.cpu_percent_of_one_core[$_.Name] = [math]::Round(($perCopy | Measure-Object -Sum).Sum) }
            $stage.cpu_percent_of_laptop = [math]::Round(($stage.cpu_percent_of_one_core.Values | Measure-Object -Sum).Sum / $cores)
            if ($stage.cpu_percent_of_laptop -ge 90) { $problems.Add("$($stage.stage): the laptop was at $($stage.cpu_percent_of_laptop)% CPU") }
            $window = "[$($stage.seconds)s]"
            $stage.kafka_send_ms = Get-Metric "sum by (service) (increase(spring_kafka_template_seconds_sum$window)) / sum by (service) (increase(spring_kafka_template_seconds_count$window)) * 1000" $to
            $stage.database_connections_max = Get-Metric "max by (service) (max_over_time(hikaricp_connections_active$window))" $to
        }
        if ($swapped -gt 1000) { $problems.Add("memory ran short: $swapped pages swapped") }
        $hostFree = @(Get-Content "$folder/host-memory.csv" -ErrorAction SilentlyContinue | ForEach-Object { [int]($_ -split ',')[1] } | Measure-Object -Minimum).Minimum
        if ($hostFree -and $hostFree -lt 500) { $problems.Add("the laptop itself ran short of memory: $hostFree MB free") }
        $sql = [ordered]@{}
        foreach ($service in 'booking', 'inventory', 'payment') {
            $row = (Invoke-Sql $service @'
SELECT (SELECT round((sum(total_exec_time) / sum(calls))::numeric, 2) FROM pg_stat_statements WHERE query LIKE '%WITH candidate AS%messaging.outbox%'),
       (SELECT round((sum(total_exec_time) / sum(calls))::numeric, 2) FROM pg_stat_statements WHERE query LIKE 'UPDATE messaging.outbox SET published_at%'),
       (SELECT round((sum(fsync_time) / nullif(sum(fsyncs), 0))::numeric, 2) FROM pg_stat_io WHERE object = 'wal')
'@) -split '\|'
            $sql[$service] = [ordered]@{ claim_query_ms = $row[0]; mark_query_ms = $row[1]; disk_flush_ms = $row[2] }
        }
        $browse = [ordered]@{}
        if ($summary) {
            foreach ($key in $summary.Keys | Where-Object { $_ -match '^http_req_duration\{stage:(\w+),name:(\w+)\}' }) {
                $null = $key -match '^http_req_duration\{stage:(\w+),name:(\w+)\}'
                $v = $summary[$key].values; $failed = $summary["http_req_failed{stage:$($Matches[1]),name:$($Matches[2])}"].values.rate
                $browse["$($Matches[1]) $($Matches[2])"] = [ordered]@{ count = $v.count; ms_p50 = [math]::Round($v.'p(50)', 1); ms_p95 = [math]::Round($v.'p(95)', 1); ms_p99 = [math]::Round($v.'p(99)', 1); failed = $failed }
            }
        }
        # How availability was answered since the stack started: from Redis, by one live read, or by sharing another's live read.
        if ($RateLimit) { Start-Sleep 16 } # Prometheus reads the counters every 15 s, and a short test may have just ended.
        $now = [DateTimeOffset]::UtcNow.ToUnixTimeSeconds()
        $cache = [ordered]@{}
        foreach ($kind in 'hit', 'miss', 'shared') { $cache[$kind] = (Get-Metric "sum by (service) (max_over_time(booking_availability_reads_total{result='$kind'}[1h]))" $now).booking }
        $limits = [ordered]@{}
        foreach ($kind in 'allowed', 'customer_limit', 'overall_limit', 'unchecked') { $limits[$kind] = (Get-Metric "sum by (service) (max_over_time(booking_rate_limit_requests_total{action='hold',result='$kind'}[1h]))" $now).booking }
        $report = [ordered]@{ test = $Test; rate_limits = [bool]$RateLimit; run = $run.Name; copies = $Copies; workers = $Workers; copy_killed_at_ms = $killedAt; provider_delay_ms = $ProviderDelayMs; k6 = $K6; host_memory_free_min_mb = $hostFree; valid = $problems.Count -eq 0; problems = @($problems); drain_seconds = $drainSeconds
            swapped_pages = $swapped; dropped_iterations = $dropped; stages = $stages; relay_sql = $sql; browse = $browse; availability_reads = $cache; holds_checked = $limits; greedy_customer = $greedy }
        $report | ConvertTo-Json -Depth 8 | Set-Content "$folder/report.json"
        $reports += $report
        Write-Output ($report.valid ? "  VALID, drained in $drainSeconds s" : "  INVALID: $($problems -join '; ')")
        foreach ($stage in $stages) {
            Write-Output ('  {0,-7} offered {1,5}/s  accepted {2,5}/s  completed {3,5}/s  p50 {4} ms  p95 {5} ms  waiting in Booking outbox {6} -> {7}, for a payment {8} -> {9}' -f $stage.stage, $stage.customers.offered_per_second,
                $stage.customers.accepted_per_second, $stage.completed_per_second, $stage.customers.confirm_ms_p50, $stage.customers.confirm_ms_p95, $stage.outbox.booking.waiting_at_start, $stage.outbox.booking.waiting_at_end,
                $stage.payment_queue.waiting_at_start, $stage.payment_queue.waiting_at_end)
        }
        if ($Test -in 'Overload', 'Greedy', 'SameSeats') {
            foreach ($stage in $stages) { Write-Output "  $($stage.stage): refused $($stage.customers.refused_per_second)/s, p95 $($stage.customers.refuse_ms_p95) ms; outcomes: $(($stage.outcomes.GetEnumerator() | ForEach-Object { "$($_.Key)=$($_.Value)" }) -join ', ')" }
            if ($greedy.Count) { Write-Output "  greedy customer: $(($greedy.GetEnumerator() | ForEach-Object { "$($_.Key)=$($_.Value)" }) -join ', ')" }
        }
        if ($killedAt) { Write-Output "  one copy killed 60 s long; outcomes: $(($stages | ForEach-Object { ($_.outcomes.GetEnumerator() | ForEach-Object { "$($_.Key)=$($_.Value)" }) -join ', ' }) -join ' | ')" }
        foreach ($page in $browse.Keys) { Write-Output "  $page`: $($browse[$page].count) requests, p50 $($browse[$page].ms_p50) ms, p95 $($browse[$page].ms_p95) ms, failed $($browse[$page].failed)" }
    }
} finally {
    if ($Keep) { Write-Output "Kept running. Remove with: docker compose -p $ProjectName down --volumes" }
    else {
        Write-Output "Removing $ProjectName and its data..."
        docker @compose --progress quiet down --volumes --remove-orphans
    }
    foreach ($name in $saved.Keys) { [Environment]::SetEnvironmentVariable($name, $saved[$name]) }
}
Write-Output "Results: $out"
if ($reports.Count -ne $runs.Count -or ($reports | Where-Object { -not $_.valid })) { Write-Output 'At least one run is INVALID.'; exit 1 }

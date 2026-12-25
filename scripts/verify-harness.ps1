# Automated AI Harness & Repository Compliance Verifier
# Usage: .\scripts\verify-harness.ps1 [-RepoRoot <path>]
# Exits 0 if all automated checks pass; exits 1 if any rule violation is found.

[CmdletBinding()]
param(
    [string]$RepoRoot = ""
)

$ErrorActionPreference = "Stop"
if ([string]::IsNullOrWhiteSpace($RepoRoot)) {
    $scriptDir = if ($PSScriptRoot) { $PSScriptRoot } else { Split-Path -Parent $MyInvocation.MyCommand.Path }
    $RepoRoot = (Resolve-Path (Join-Path $scriptDir "..")).Path
} else {
    $RepoRoot = (Resolve-Path $RepoRoot).Path
}

$utf8 = [System.Text.UTF8Encoding]::new($false)
$failures = [System.Collections.Generic.List[string]]::new()

function Add-Failure([string]$ruleId, [string]$message) {
    $failures.Add("[$ruleId] $message")
}

function Get-RelativePath([string]$fullPath) {
    if ($fullPath.StartsWith($RepoRoot, [System.StringComparison]::OrdinalIgnoreCase)) {
        return $fullPath.Substring($RepoRoot.Length).TrimStart('\', '/')
    }
    return $fullPath
}

function Read-SafeLines([string]$path, [string]$ruleId) {
    if (-not (Test-Path -LiteralPath $path -PathType Leaf)) {
        Add-Failure $ruleId "Missing required file: $(Get-RelativePath $path)"
        return $null
    }
    return [System.IO.File]::ReadAllLines($path, $utf8)
}

function Strip-YamlComment([string]$line) {
    $inSingle = $false
    $inDouble = $false
    $escaped = $false
    for ($i = 0; $i -lt $line.Length; $i++) {
        $c = $line[$i]
        if ($inDouble) {
            if ($escaped) { $escaped = $false }
            elseif ($c -eq '\') { $escaped = $true }
            elseif ($c -eq '"') { $inDouble = $false }
        } elseif ($inSingle) {
            if ($c -eq "'") { $inSingle = $false }
        } else {
            if ($c -eq '"') { $inDouble = $true }
            elseif ($c -eq "'") { $inSingle = $true }
            elseif ($c -eq '#' -and ($i -eq 0 -or [char]::IsWhiteSpace($line[$i - 1]))) {
                return $line.Substring(0, $i)
            }
        }
    }
    return $line
}

function Strip-JavaComments([string]$source) {
    $sb = [System.Text.StringBuilder]::new($source.Length)
    $i = 0
    $n = $source.Length
    while ($i -lt $n) {
        $c = $source[$i]
        $next = if ($i + 1 -lt $n) { $source[$i + 1] } else { [char]0 }
        # Text block """ ... """
        if ($c -eq '"' -and $i + 2 -lt $n -and $source[$i + 1] -eq '"' -and $source[$i + 2] -eq '"') {
            [void]$sb.Append('"""')
            $i += 3
            while ($i -lt $n) {
                if ($source[$i] -eq '\' -and $i + 1 -lt $n) {
                    [void]$sb.Append($source[$i]).Append($source[$i + 1])
                    $i += 2
                } elseif ($source[$i] -eq '"' -and $i + 2 -lt $n -and $source[$i + 1] -eq '"' -and $source[$i + 2] -eq '"') {
                    [void]$sb.Append('"""')
                    $i += 3
                    break
                } else {
                    [void]$sb.Append($source[$i])
                    $i++
                }
            }
        } elseif ($c -eq '"' -or $c -eq "'") {
            $quote = $c
            [void]$sb.Append($c)
            $i++
            while ($i -lt $n) {
                $ch = $source[$i]
                [void]$sb.Append($ch)
                $i++
                if ($ch -eq '\' -and $i -lt $n) {
                    [void]$sb.Append($source[$i])
                    $i++
                } elseif ($ch -eq $quote) {
                    break
                }
            }
        } elseif ($c -eq '/' -and $next -eq '/') {
            $i += 2
            while ($i -lt $n -and $source[$i] -ne "`n" -and $source[$i] -ne "`r") {
                $i++
            }
        } elseif ($c -eq '/' -and $next -eq '*') {
            $i += 2
            while ($i + 1 -lt $n -and -not ($source[$i] -eq '*' -and $source[$i + 1] -eq '/')) {
                if ($source[$i] -eq "`n") { [void]$sb.Append("`n") }
                $i++
            }
            $i = [Math]::Min($n, $i + 2)
        } else {
            [void]$sb.Append($c)
            $i++
        }
    }
    return $sb.ToString()
}

function Test-FrontmatterHasGlobs([string[]]$frontmatterLines) {
    for ($i = 0; $i -lt $frontmatterLines.Length; $i++) {
        $line = Strip-YamlComment $frontmatterLines[$i]
        if ($line -match '^\s*globs\s*:\s*(.*)$') {
            $inline = $Matches[1].Trim()
            if (-not [string]::IsNullOrWhiteSpace($inline)) {
                return $true
            }
            for ($j = $i + 1; $j -lt $frontmatterLines.Length; $j++) {
                $nextLine = Strip-YamlComment $frontmatterLines[$j]
                if ([string]::IsNullOrWhiteSpace($nextLine)) { continue }
                if ($nextLine -match '^\s*-\s+\S+') { return $true }
                break
            }
        }
    }
    return $false
}

Write-Host "Running CashFlow AI Harness verifier against: $RepoRoot" -ForegroundColor Cyan

$localPathPattern = '(?i)(file:/{1,3}|(?<![A-Za-z0-9_])[A-Z]:[/\\](?!\s|$)|/(?:Users|home)/[A-Za-z0-9._-]+/)'
$exerciseV3Pattern = '(?i)(cashflow[-_]?v3|com\.cashflow\.v3|/api/v3/|\bCashFlow\s+V3\b)'
$exerciseCouplingPattern = '(?i)(\b8082\b|\b8080\b|\bSQL2025\b|\bcashflow_db\b|\bcashflow_v3_db\b)'

# 1. YAML frontmatter, globs scoping, Rule IDs & exercise-coupling check in .agents/**/*.md
$agentsDir = Join-Path $RepoRoot ".agents"
$agentMdFiles = @()
if (-not (Test-Path -LiteralPath $agentsDir -PathType Container)) {
    Add-Failure "HARNESS-01" "Missing .agents/ directory"
} else {
    $agentMdFiles = @(Get-ChildItem -Path $agentsDir -Recurse -Filter *.md -File)
    if ($agentMdFiles.Count -eq 0) {
        Add-Failure "HARNESS-01" "No Markdown files found under .agents/"
    }

    $rulesDir = Join-Path $agentsDir "rules"
    $ruleFiles = @()
    if (-not (Test-Path -LiteralPath $rulesDir -PathType Container)) {
        Add-Failure "HARNESS-02" "Missing .agents/rules/ directory"
    } else {
        $ruleFiles = @(Get-ChildItem -Path $rulesDir -Filter *.md -File)
        if ($ruleFiles.Count -eq 0) {
            Add-Failure "HARNESS-02" "No rule files found under .agents/rules/"
        }
    }

    foreach ($file in $agentMdFiles) {
        $lines = [System.IO.File]::ReadAllLines($file.FullName, $utf8)
        $rel = Get-RelativePath $file.FullName
        if ($lines.Length -eq 0 -or $lines[0] -cne "---") {
            Add-Failure "HARNESS-01" "$rel must start at line 1 col 1 with '---' (no leading spaces)"
            continue
        }
        $closingIdx = -1
        for ($i = 1; $i -lt $lines.Length; $i++) {
            if ($lines[$i] -ceq "---") {
                $closingIdx = $i
                break
            }
        }
        if ($closingIdx -lt 2) {
            Add-Failure "HARNESS-01" "$rel must have valid opening and closing '---' YAML frontmatter delimiters"
            continue
        }

        $isRuleFile = ($file.DirectoryName.TrimEnd('\', '/').Equals($rulesDir.TrimEnd('\', '/'), [System.StringComparison]::OrdinalIgnoreCase))
        if ($isRuleFile) {
            $fmLines = @($lines[1..($closingIdx - 1)])
            if (-not (Test-FrontmatterHasGlobs $fmLines)) {
                Add-Failure "HARNESS-02" "$rel must declare 'globs:' with at least one path pattern inside YAML frontmatter"
            }
            $rawRule = $lines -join "`n"
            if ($rawRule -match $exerciseCouplingPattern) {
                Add-Failure "HARNESS-03" "$rel must not hardcode exercise-specific runtime literals (8082/8080/SQL2025/cashflow_db)"
            }
        }
    }

    if ($ruleFiles.Count -gt 0) {
        $rulesContent = ($ruleFiles | ForEach-Object { [System.IO.File]::ReadAllText($_.FullName, $utf8) }) -join "`n"
        foreach ($prefix in @("TDD-01", "JPA-01", "KFK-01", "CON-01", "SEC-01")) {
            if ($rulesContent -notmatch [regex]::Escape($prefix)) {
                Add-Failure "HARNESS-02" "Missing canonical Rule ID '$prefix' in .agents/rules/"
            }
        }
    }
}

# Check AGENTS.md for exercise-specific runtime coupling
$agentsMdPath = Join-Path $RepoRoot "AGENTS.md"
$agentsMdLines = Read-SafeLines $agentsMdPath "SEC-02"
if ($null -ne $agentsMdLines) {
    if (($agentsMdLines -join "`n") -match $exerciseCouplingPattern) {
        Add-Failure "HARNESS-03" "AGENTS.md must delegate project runtime literals (8082/8080/SQL2025/cashflow_db) to specs/PLAN.md"
    }
}

# 2. application*.yml Kafka, JPA & Secret hygiene (KFK-01/03/04, JPA-02/05, SEC-01)
$resourcesDir = Join-Path $RepoRoot "src\main\resources"
$appYmlPath = Join-Path $resourcesDir "application.yml"
$appYmlLines = Read-SafeLines $appYmlPath "SEC-02"
$appYmlActive = ""

$allYamlFiles = @()
if (Test-Path -LiteralPath $resourcesDir -PathType Container) {
    $allYamlFiles = @(Get-ChildItem -Path $resourcesDir -Filter "application*.yml" -File)
}
foreach ($yf in $allYamlFiles) {
    $yLines = [System.IO.File]::ReadAllLines($yf.FullName, $utf8)
    $relYaml = Get-RelativePath $yf.FullName
    foreach ($line in $yLines) {
        $clean = Strip-YamlComment $line
        if ([string]::IsNullOrWhiteSpace($clean)) { continue }
        if ($clean -match '^\s*[\w.-]*(?:password|secret|api[-_]?key|token)\s*:\s*(.*)$') {
            $val = $Matches[1].Trim()
            if (-not [string]::IsNullOrWhiteSpace($val) -and $val -notmatch "^['""]?\$\{[A-Z0-9_]+:?\}['""]?$") {
                Add-Failure "SEC-01" "$relYaml contains hardcoded or non-empty fallback secret: $line"
            }
        }
        if ($clean -match '(?i)\bpassword\s*=\s*([^;''"\s]+)') {
            $urlPw = $Matches[1].Trim()
            if ($urlPw -notmatch '^\$\{[A-Z0-9_]+:?\}$') {
                Add-Failure "SEC-01" "$relYaml embeds non-placeholder password in URL: $line"
            }
        }
    }
}

if ($null -ne $appYmlLines) {
    $activeLines = @($appYmlLines | ForEach-Object { Strip-YamlComment $_ })
    $appYmlActive = $activeLines -join "`n"

    if ($appYmlActive -match "(?m)^\s*acks\s*:\s*['""]?[01]['""]?\s*$") {
        Add-Failure "KFK-01" "application.yml must not set acks: 0 or acks: 1"
    }
    if ($appYmlActive -notmatch "(?m)^\s*acks\s*:\s*['""]?all['""]?\s*$") {
        Add-Failure "KFK-01" "application.yml must actively set acks: all"
    }
    if ($appYmlActive -notmatch "(?m)^\s*enable\.idempotence\s*:\s*true\s*$") {
        Add-Failure "KFK-01" "application.yml must actively set enable.idempotence: true"
    }
    if ($appYmlActive -notmatch "(?m)^\s*value-deserializer\s*:\s*org\.springframework\.kafka\.support\.serializer\.ErrorHandlingDeserializer\s*$") {
        Add-Failure "KFK-03" "application.yml must actively configure ErrorHandlingDeserializer"
    }
    if ($appYmlActive -notmatch "(?m)^\s*enable-auto-commit\s*:\s*false\s*$") {
        Add-Failure "KFK-04" "application.yml must actively set enable-auto-commit: false"
    }
    if ($appYmlActive -notmatch "(?m)^\s*open-in-view\s*:\s*false\s*$") {
        Add-Failure "JPA-05" "application.yml must actively set open-in-view: false"
    }
    if ($appYmlActive -notmatch "(?m)^\s*ddl-auto\s*:\s*none\s*$") {
        Add-Failure "JPA-05" "application.yml must actively set ddl-auto: none"
    }
    if ($appYmlActive -notmatch "useBulkCopyForBatchInsert=true") {
        Add-Failure "JPA-02" "application.yml must enable useBulkCopyForBatchInsert=true"
    }
    if ($appYmlActive -match "hibernate\.jdbc\.batch_size") {
        Add-Failure "JPA-02" "application.yml must not configure hibernate.jdbc.batch_size with IDENTITY entities"
    }
}

# 3. Java source rules: no @Data on @Entity (JPA-01) & no hidden :default fallbacks (SEC-01)
$mainJavaDir = Join-Path $RepoRoot "src\main\java"
$mainJavaFiles = @()
if (-not (Test-Path -LiteralPath $mainJavaDir -PathType Container)) {
    Add-Failure "JPA-01" "Missing src/main/java directory"
} else {
    $mainJavaFiles = @(Get-ChildItem -Path $mainJavaDir -Recurse -Filter *.java -File)
    foreach ($jf in $mainJavaFiles) {
        $raw = [System.IO.File]::ReadAllText($jf.FullName, $utf8)
        $codeOnly = Strip-JavaComments $raw
        $rel = Get-RelativePath $jf.FullName

        $isEntity = $codeOnly -match '(?:@jakarta\.persistence\.Entity\b|@Entity\b)'
        $usesLombokData = $codeOnly -match '(?:@lombok\.Data\b|@Data\b|import\s+lombok\.Data\s*;)'
        if ($isEntity -and $usesLombokData) {
            Add-Failure "JPA-01" "$rel uses Lombok @Data on a JPA @Entity"
        }
        if ($codeOnly -match '@Value\s*\(\s*(?:value\s*=\s*)?"[^"]*\$\{[^"}]+:[^"]*\}[^"]*"' -or
            $codeOnly -match '(?s)@KafkaListener\s*\([^)]*\$\{[^"}]+:[^"]*\}[^)]*\)') {
            Add-Failure "SEC-01" "$rel contains hidden ':default' fallback in @Value/@KafkaListener"
        }
    }
}

# 4. Port, topic, consumer group sync (SEC-02)
$readmePath = Join-Path $RepoRoot "README.md"
$planPath = Join-Path $RepoRoot "specs\PLAN.md"
$readmeLines = Read-SafeLines $readmePath "SEC-02"
$planLines = Read-SafeLines $planPath "SEC-02"
$readmeRaw = if ($null -ne $readmeLines) { $readmeLines -join "`n" } else { "" }
$planRaw = if ($null -ne $planLines) { $planLines -join "`n" } else { "" }

if (-not [string]::IsNullOrWhiteSpace($appYmlActive)) {
    if ($appYmlActive -match '(?m)^\s*port\s*:\s*[''"]?\$\{SERVER_PORT:(\d+)\}[''"]?\s*$') {
        $port = $Matches[1]
        if ($readmeRaw -notmatch "localhost:$port") {
            Add-Failure "SEC-02" "README.md does not reference configured port localhost:$port"
        }
        if ($planRaw -notmatch "localhost:$port") {
            Add-Failure "SEC-02" "specs/PLAN.md does not reference configured port localhost:$port"
        }
        if ($port -ne "8080" -and ($readmeRaw -match "localhost:8080" -or $planRaw -match "localhost:8080")) {
            Add-Failure "SEC-02" "README.md or specs/PLAN.md contains mismatched port localhost:8080"
        }
    } else {
        Add-Failure "SEC-02" "application.yml must declare server.port via SERVER_PORT placeholder"
    }

    if ($appYmlActive -match '(?m)^\s*group-id\s*:\s*[''"]?([^\s''"]+)[''"]?\s*$') {
        $groupId = $Matches[1]
        if ($readmeRaw -notmatch [regex]::Escape($groupId) -or $planRaw -notmatch [regex]::Escape($groupId)) {
            Add-Failure "SEC-02" "Consumer group '$groupId' is out of sync with README.md or specs/PLAN.md"
        }
    } else {
        Add-Failure "SEC-02" "application.yml is missing active spring.kafka.consumer.group-id"
    }

    if ($appYmlActive -match '(?m)^\s*transactions\s*:\s*[''"]?([^\s''"]+)[''"]?\s*$') {
        $txTopic = $Matches[1]
        if ($readmeRaw -notmatch [regex]::Escape($txTopic) -or $planRaw -notmatch [regex]::Escape($txTopic)) {
            Add-Failure "SEC-02" "Kafka topic '$txTopic' is out of sync with README.md or specs/PLAN.md"
        }
    } else {
        Add-Failure "SEC-02" "application.yml is missing active cashflow.kafka.topic.transactions"
    }
}

# 5. Zero local absolute paths (SEC-03)
$localPathCandidates = [System.Collections.Generic.List[string]]::new()
foreach ($p in @(
    $readmePath,
    $agentsMdPath,
    $planPath,
    (Join-Path $RepoRoot "specs\hvt-post-audit.md"),
    (Join-Path $RepoRoot "docker-compose.yml")
)) {
    if (Test-Path -LiteralPath $p -PathType Leaf) { $localPathCandidates.Add($p) }
}
foreach ($yf in $allYamlFiles) { $localPathCandidates.Add($yf.FullName) }
foreach ($am in $agentMdFiles) { $localPathCandidates.Add($am.FullName) }

foreach ($f in $localPathCandidates) {
    $raw = [System.IO.File]::ReadAllText($f, $utf8)
    if ($raw -match $localPathPattern) {
        Add-Failure "SEC-03" "$(Get-RelativePath $f) contains a local machine absolute path"
    }
}

# 6. Zero exercise v3 naming leakage across code, config, schema, and docs (SEC-04)
$v3Candidates = [System.Collections.Generic.List[string]]::new()
foreach ($p in @(
    (Join-Path $RepoRoot "pom.xml"),
    (Join-Path $RepoRoot "docker-compose.yml"),
    (Join-Path $resourcesDir "schema.sql"),
    $readmePath,
    $agentsMdPath,
    $planPath,
    (Join-Path $RepoRoot "specs\hvt-post-audit.md")
)) {
    if (Test-Path -LiteralPath $p -PathType Leaf) { $v3Candidates.Add($p) }
}
foreach ($yf in $allYamlFiles) { $v3Candidates.Add($yf.FullName) }
foreach ($am in $agentMdFiles) { $v3Candidates.Add($am.FullName) }
foreach ($jf in $mainJavaFiles) { $v3Candidates.Add($jf.FullName) }

foreach ($f in $v3Candidates) {
    $raw = [System.IO.File]::ReadAllText($f, $utf8)
    if ($raw -match $exerciseV3Pattern) {
        Add-Failure "SEC-04" "$(Get-RelativePath $f) leaks exercise 'v3' naming"
    }
}

if ($failures.Count -gt 0) {
    Write-Host "`nHARNESS VERIFICATION FAILED ($($failures.Count) issue(s)):" -ForegroundColor Red
    foreach ($item in $failures) {
        Write-Host "  - $item" -ForegroundColor Red
    }
    exit 1
}

Write-Host "HARNESS VERIFICATION PASSED: All automated checks (Frontmatter, Rule IDs, Coupling, Kafka, JPA, Secrets, Sync, Naming) are GREEN." -ForegroundColor Green
exit 0

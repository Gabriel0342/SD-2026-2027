<#
.SYNOPSIS
    Compiles and runs the TPF leader (Sprint E2-04).

.DESCRIPTION
    Run it from anywhere; it always works from the folder where this script lives
    (Sprints/E2-04), which is also the leader's data folder (master.key, registos.log,
    eventos-lider.txt, selados/).

.EXAMPLE
    .\executar.ps1                          # compile and start the bot
    .\executar.ps1 -Test                    # compile and run the automatic tests (no Discord)
    .\executar.ps1 -Check                   # verify every chunk in selados/ (SealedCheck)
    .\executar.ps1 -ArchiveCheck -ArchiveArgs @('pasta-lider', 'dados-replica-a')
    .\executar.ps1 -Selagem 2000            # seal chunks 2 s after the first record
    .\executar.ps1 -ChunkMax 16384          # seal chunks at 16 KB
    .\executar.ps1 -EsperaManifesto 10000   # manifest wait of the total recovery (default here: 35000)
    .\executar.ps1 -RegistarComandos        # register the slash commands again

    If PowerShell blocks the script:
    powershell -ExecutionPolicy Bypass -File .\executar.ps1
#>
param(
    [switch]$Test,              # run "mvn test" instead of starting the bot
    [switch]$Check,             # run the offline SealedCheck tool
    [switch]$ArchiveCheck,      # run the offline ArquivoCheck tool
    [string[]]$ArchiveArgs = @(),
    [switch]$RegistarComandos,  # -Dtpf.registarComandos=true
    [int]$Selagem,              # -Dtpf.selagem=<ms>   (SELAGEM_MS, default 5000)
    [int]$ChunkMax,             # -Dtpf.chunkMax=<bytes> (CHUNK_MAX_BYTES, default 65536)
    # -Dtpf.esperaManifesto=<ms> (ESPERA_MANIFESTO_MS, default 10000). A replica reconnects with an
    # exponential backoff of up to 30 s, so the total recovery trials wait 35 s for every replica.
    [int]$EsperaManifesto = 35000
)

$ErrorActionPreference = 'Stop'

# Always work from this folder, no matter where the script was called from.
Set-Location $PSScriptRoot

# --- 1. Prerequisites --------------------------------------------------------

foreach ($tool in 'java', 'mvn') {
    if (-not (Get-Command $tool -ErrorAction SilentlyContinue)) {
        Write-Host "ERRO: '$tool' nao esta instalado ou nao esta no PATH." -ForegroundColor Red
        exit 1
    }
}

# The bot needs the Discord token, either in .env or in an environment variable.
$hasToken = $env:DISCORD_BOT_TOKEN -or
            ((Test-Path '.env') -and (Select-String -Path '.env' -Pattern '^\s*DISCORD_BOT_TOKEN\s*=\s*\S' -Quiet))
if (-not $Test -and -not $Check -and -not $ArchiveCheck -and -not $hasToken) {
    Write-Host 'ERRO: falta o token. Cria o ficheiro .env nesta pasta com:' -ForegroundColor Red
    Write-Host '      DISCORD_BOT_TOKEN=o-teu-token-aqui'
    exit 1
}

# master.key is created by the leader on its very first start.
if (Test-Path 'master.key') {
    Write-Host 'master.key encontrada (32 bytes). Nao a apagues: sem ela os chunks ja selados deixam de abrir.'
} else {
    Write-Host 'master.key ainda nao existe: o lider cria-a sozinho no primeiro arranque.'
}

# --- 2. Compile ----------------------------------------------------------------

$compileModule = if ($ArchiveCheck) { 'tpf-replica' } else { 'tpf-lider' }
Write-Host "`n>> mvn -pl $compileModule compile" -ForegroundColor Cyan
& mvn -pl $compileModule compile
if ($LASTEXITCODE -ne 0) {
    Write-Host 'ERRO: a compilacao falhou.' -ForegroundColor Red
    exit $LASTEXITCODE
}

# --- 3. Run --------------------------------------------------------------------

# Arguments are built as an array of strings: PowerShell 5.1 would otherwise split
# "-Dtpf.selagem=2000" at the dot and Maven would reject it.
if ($Test) {
    $mvnArgs = @('-pl', 'tpf-lider', 'test')
} elseif ($Check) {
    $mvnArgs = @('-pl', 'tpf-lider', 'exec:java', '-Dexec.mainClass=tpf.SealedCheck')
} elseif ($ArchiveCheck) {
    if ($ArchiveArgs.Count -lt 2) {
        Write-Host 'ERRO: -ArchiveCheck requer a pasta do líder e pelo menos uma pasta de réplica.' -ForegroundColor Red
        exit 2
    }
    $quotedArgs = $ArchiveArgs | ForEach-Object { '"' + $_.Replace('"', '\"') + '"' }
    $mvnArgs = @('-pl', 'tpf-replica', 'exec:java', '-Dexec.mainClass=tpf.ArquivoCheck',
        ("-Dexec.args=" + ($quotedArgs -join ' ')))
} else {
    $mvnArgs = @('-pl', 'tpf-lider', 'exec:java')
    if ($PSBoundParameters.ContainsKey('Selagem'))  { $mvnArgs += "-Dtpf.selagem=$Selagem" }
    if ($PSBoundParameters.ContainsKey('ChunkMax')) { $mvnArgs += "-Dtpf.chunkMax=$ChunkMax" }
    $mvnArgs += "-Dtpf.esperaManifesto=$EsperaManifesto"
    if ($RegistarComandos)                          { $mvnArgs += '-Dtpf.registarComandos=true' }
}

Write-Host ("`n>> mvn " + ($mvnArgs -join ' ')) -ForegroundColor Cyan
if (-not $Test -and -not $Check) {
    Write-Host '(o bot corre ate carregares Ctrl+C)' -ForegroundColor DarkGray
}
& mvn @mvnArgs
exit $LASTEXITCODE

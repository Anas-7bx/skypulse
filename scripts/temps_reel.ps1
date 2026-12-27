# Equivalent Windows de scripts/temps_reel.sh : lance et surveille les programmes du flux temps reel
# (hors Docker) : producteur OpenSky -> Kafka, streaming Spark Kafka -> Delta, prediction ETA, interface MLflow.
# Chaque programme tourne dans une boucle qui le relance 30 s apres un arret (crash, coupure reseau,
# reveil du PC...). Un processus "veille" empeche la mise en veille tant que le flux tourne.
#
# Usage (depuis la racine du projet) :
#   powershell -ExecutionPolicy Bypass -File scripts\temps_reel.ps1 demarrer | arreter | etat | journaux [nom]
#   PID dans run\, journaux dans logs\<nom>.log (et logs\<nom>.relances.log pour les relances).
# Demarrage automatique a l'ouverture de session : ... installer (tache planifiee), retrait : ... desinstaller.
param(
    [Parameter(Position = 0)][string]$Action = "etat",
    [Parameter(Position = 1)][string]$Arg1,
    [Parameter(Position = 2)][string]$Arg2
)
$ErrorActionPreference = "Stop"
$Racine = Split-Path -Parent $PSScriptRoot
$Run = Join-Path $Racine "run"
$Logs = Join-Path $Racine "logs"
New-Item -ItemType Directory -Force -Path $Run, $Logs | Out-Null
$Script = $MyInvocation.MyCommand.Path
$Tache = "SkyPulse temps reel"

# nom -> commande (lancee depuis la racine, venv en tete du PATH, .env charge)
$Programmes = [ordered]@{
    opensky_producer  = "python scripts/ingest_opensky.py"
    opensky_streaming = "python spark_jobs/bronze_to_silver_opensky.py"
    eta_live          = "python spark_jobs/predict_eta_live.py"
    mlflow_ui         = "mlflow ui --backend-store-uri sqlite:///mlflow/mlflow.db --host 127.0.0.1 --port 5001"
}

function Test-Vivant([string]$Nom) {
    $f = Join-Path $Run "$Nom.pid"
    if (-not (Test-Path $f)) { return $false }
    $p = [int](Get-Content $f -ErrorAction SilentlyContinue)
    return [bool](Get-Process -Id $p -ErrorAction SilentlyContinue)
}

function Test-Port([int]$Port) {
    return [bool](Get-NetTCPConnection -State Listen -LocalPort $Port -ErrorAction SilentlyContinue)
}

function Import-DotEnv {
    # Ne lit que les lignes CLE=valeur : le .env peut contenir des lignes en trop (cle SSH sur plusieurs lignes).
    $f = Join-Path $Racine ".env"
    if (-not (Test-Path $f)) { return }
    foreach ($ligne in Get-Content $f -Encoding UTF8) {
        if ($ligne -match '^\s*([A-Za-z_][A-Za-z0-9_]*)=(.*)$') {
            $v = $Matches[2].Trim()
            if ($v.Length -ge 2 -and (($v[0] -eq '"' -and $v[-1] -eq '"') -or ($v[0] -eq "'" -and $v[-1] -eq "'"))) {
                $v = $v.Substring(1, $v.Length - 2)
            }
            [Environment]::SetEnvironmentVariable($Matches[1], $v, "Process")
        }
    }
}

function Invoke-Superviser([string]$Nom, [string]$Commande) {
    Set-Location $Racine
    Import-DotEnv
    $env:PATH = (Join-Path $Racine ".venv\Scripts") + ";" + $env:PATH
    $env:SPARK_LOCAL_IP = "127.0.0.1"
    $env:PYTHONUNBUFFERED = "1"
    $env:PYTHONIOENCODING = "utf-8"
    $env:MLFLOW_DISABLE_AGENT_HINT = "1"
    $journal = Join-Path $Logs "$Nom.log"
    $relances = Join-Path $Logs "$Nom.relances.log"
    while ($true) {
        "{0:yyyy-MM-dd HH:mm:ss} demarrage" -f (Get-Date) | Add-Content $relances
        if (Test-Path $journal) { Move-Item -Force $journal (Join-Path $Logs "$Nom.precedent.log") }
        $p = Start-Process -FilePath "cmd.exe" -ArgumentList "/c $Commande > `"$journal`" 2>&1" `
            -WorkingDirectory $Racine -WindowStyle Hidden -PassThru
        $p.WaitForExit()
        "{0:yyyy-MM-dd HH:mm:ss} arret (code {1}), relance dans 30 s" -f (Get-Date), $p.ExitCode | Add-Content $relances
        Start-Sleep -Seconds 30
    }
}

function Invoke-Veille {
    # Equivalent de caffeinate : ES_CONTINUOUS | ES_SYSTEM_REQUIRED, valable tant que ce processus tourne.
    Add-Type -Namespace SkyPulse -Name Power -MemberDefinition '[DllImport("kernel32.dll")] public static extern uint SetThreadExecutionState(uint f);'
    while ($true) {
        [void][SkyPulse.Power]::SetThreadExecutionState([uint32]2147483649)
        Start-Sleep -Seconds 30
    }
}

function Start-Detache([string]$Nom, [string[]]$Arguments) {
    $p = Start-Process -FilePath "powershell.exe" -WindowStyle Hidden -PassThru -ArgumentList (
        @("-NoProfile", "-ExecutionPolicy", "Bypass", "-File", "`"$Script`"") + $Arguments)
    Set-Content -Path (Join-Path $Run "$Nom.pid") -Value $p.Id
    return $p.Id
}

function Invoke-Demarrer {
    foreach ($nom in $Programmes.Keys) {
        if (Test-Vivant $nom) { Write-Host "  ${nom} : deja lance (PID $(Get-Content (Join-Path $Run "$nom.pid")))"; continue }
        if ($nom -eq "mlflow_ui" -and (Test-Port 5001)) {
            Write-Host "  ${nom} : le port 5001 est deja pris (MLflow lance a la main ?) : ignore"; continue
        }
        $id = Start-Detache $nom @("_superviser", $nom, "`"$($Programmes[$nom])`"")
        Write-Host "  ${nom} : lance (PID $id), journal logs\$nom.log"
    }
    if (-not (Test-Vivant "veille")) {
        [void](Start-Detache "veille" @("_veille"))
        Write-Host "  veille : mise en veille bloquee tant que le flux tourne"
    }
}

function Invoke-Arreter {
    foreach ($f in Get-ChildItem (Join-Path $Run "*.pid") -ErrorAction SilentlyContinue) {
        $nom = $f.BaseName
        $p = [int](Get-Content $f.FullName)
        if (Get-Process -Id $p -ErrorAction SilentlyContinue) {
            & taskkill.exe /PID $p /T /F | Out-Null   # le superviseur et tout son arbre (cmd, python, java)
            Write-Host "  $nom : arrete"
        }
        Remove-Item $f.FullName -Force
    }
}

function Invoke-Etat {
    foreach ($nom in @($Programmes.Keys) + "veille") {
        if (Test-Vivant $nom) {
            $r = Join-Path $Logs "$nom.relances.log"
            $n = if (Test-Path $r) { @(Select-String -Path $r -Pattern "arret" -SimpleMatch).Count } else { 0 }
            $suffixe = if ($n -gt 0) { ", relance $n fois" } else { "" }
            "  {0,-18} en marche (PID {1}){2}" -f $nom, (Get-Content (Join-Path $Run "$nom.pid")), $suffixe
        } else {
            "  {0,-18} arrete" -f $nom
        }
    }
}

function Invoke-Installer {
    $action = New-ScheduledTaskAction -Execute "powershell.exe" `
        -Argument "-NoProfile -ExecutionPolicy Bypass -WindowStyle Hidden -File `"$Script`" demarrer" -WorkingDirectory $Racine
    $declencheur = New-ScheduledTaskTrigger -AtLogOn -User $env:USERNAME
    Register-ScheduledTask -TaskName $Tache -Action $action -Trigger $declencheur -Force | Out-Null
    Write-Host "Tache planifiee installee : le flux temps reel demarrera a chaque ouverture de session ($Tache)"
}

function Invoke-Desinstaller {
    Unregister-ScheduledTask -TaskName $Tache -Confirm:$false -ErrorAction SilentlyContinue
    Write-Host "Tache planifiee retiree (les programmes en cours ne sont pas arretes : temps_reel.ps1 arreter)"
}

switch ($Action) {
    "demarrer"     { Invoke-Demarrer }
    "arreter"      { Invoke-Arreter }
    "etat"         { Invoke-Etat }
    "journaux"     {
        $nom = if ($Arg1) { $Arg1 } else { "eta_live" }
        Get-Content (Join-Path $Logs "$nom.log") -Tail 30 -Wait
    }
    "installer"    { Invoke-Installer }
    "desinstaller" { Invoke-Desinstaller }
    "_superviser"  { Invoke-Superviser $Arg1 $Arg2 }
    "_veille"      { Invoke-Veille }
    default        { Get-Content $Script -TotalCount 11 | Select-Object -Skip 1; exit 1 }
}

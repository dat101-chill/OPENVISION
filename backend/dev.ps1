param([ValidateSet('test','smoke','serve','switch','worker-smoke','worker','worker-loop','scheduler-smoke','recovery-smoke','review-smoke','review-runtime-smoke')][string]$Mode='test')
$ErrorActionPreference='Stop'
$root=$PSScriptRoot
$tool=Join-Path (Split-Path -Parent $root) 'toolchains'
$localCargo = Join-Path $tool 'cargo'
$localRustup = Join-Path $tool 'rustup'
if ((Test-Path -LiteralPath (Join-Path $localCargo 'bin/cargo.exe')) -and
    (Test-Path -LiteralPath (Join-Path $localRustup 'toolchains'))) {
  $env:RUSTUP_HOME = $localRustup
  $env:CARGO_HOME = $localCargo
  $env:Path = "$env:CARGO_HOME\bin;$env:Path"
}
if (-not (Get-Command cargo -ErrorAction SilentlyContinue)) {
  throw 'Install Rust and make cargo available on PATH before running this script.'
}
$env:CARGO_BUILD_JOBS='2'
Push-Location -LiteralPath $root
try {
  if ($Mode -eq 'test') { cargo test --locked; if($LASTEXITCODE -ne 0){throw 'Rust tests failed'} }
  elseif ($Mode -eq 'review-runtime-smoke') {
    cargo build --locked --offline
    if($LASTEXITCODE -ne 0){throw 'build failed'}
    py -3 -B review_runtime_smoke.py --runtime fake --suite m1
    if($LASTEXITCODE -ne 0){throw 'runtime fake M1 failed'}
    py -3 -B review_runtime_smoke.py --runtime fake --suite frozen
    if($LASTEXITCODE -ne 0){throw 'runtime fake frozen failed'}
  }
  elseif ($Mode -eq 'review-smoke') {
    cargo build --locked --offline
    if($LASTEXITCODE -ne 0){throw 'build failed'}
    py -3 -B review_http_smoke.py
    if($LASTEXITCODE -ne 0){throw 'review HTTP smoke failed'}
    py -3 -B review_loop_smoke.py
    if($LASTEXITCODE -ne 0){throw 'review loop smoke failed'}
  }
  elseif ($Mode -eq 'smoke') { cargo build --locked; if($LASTEXITCODE -ne 0){throw 'build failed'}; py -3 smoke.py; if($LASTEXITCODE -ne 0){throw 'smoke failed'} }
  elseif ($Mode -eq 'switch') { cargo run --locked --bin model_broker_smoke; if($LASTEXITCODE -ne 0){throw 'model switch smoke blocked or failed'} }
  elseif ($Mode -eq 'worker-smoke') { cargo build --locked; if($LASTEXITCODE -ne 0){throw 'build failed'}; py -3 worker_http_smoke.py; if($LASTEXITCODE -ne 0){throw 'worker smoke failed'} }
  elseif ($Mode -eq 'scheduler-smoke') { cargo build --locked; if($LASTEXITCODE -ne 0){throw 'build failed'}; py -3 scheduler_http_smoke.py; if($LASTEXITCODE -ne 0){throw 'scheduler smoke failed'} }
  elseif ($Mode -eq 'recovery-smoke') { cargo build --locked; if($LASTEXITCODE -ne 0){throw 'build failed'}; py -3 worker_recovery_smoke.py; if($LASTEXITCODE -ne 0){throw 'recovery smoke failed'} }
  elseif ($Mode -eq 'worker-loop') { if (-not $env:VISION_DB_PATH) {throw 'Set explicit VISION_DB_PATH for demo database first.'}; $env:VISION_DEMO='1'; cargo run --locked --bin worker_loop; if($LASTEXITCODE -ne 0){throw 'worker loop stopped'} }
  elseif ($Mode -eq 'worker') { if (-not $env:VISION_DB_PATH) {throw 'Set explicit VISION_DB_PATH for demo database first.'}; $env:VISION_DEMO='1'; cargo run --locked --bin worker_drain; if($LASTEXITCODE -ne 0){throw 'worker stopped'} }
  else {
    if (-not $env:VISION_API_TOKEN -or $env:VISION_API_TOKEN.Length -lt 24) {throw 'Set VISION_API_TOKEN in the current session; minimum 24 chars.'}
    $env:VISION_DEMO='1'
    cargo run --locked; if($LASTEXITCODE -ne 0){throw 'server exited with failure'}
  }
} finally { Pop-Location }


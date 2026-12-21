$ErrorActionPreference = 'Stop'

$version = '22.1.8'
$sha256 = '16e5709785fef73c854646241c4a92c5cd574318d1b33c63330dd7721903e55c'
$clang = $null
$candidate = Join-Path $env:ProgramFiles 'LLVM/bin/clang-cl.exe'
if (Test-Path -LiteralPath $candidate) {
    $reported = (& $candidate --version) -join "`n"
    if ($LASTEXITCODE -eq 0 -and $reported -match '\b22\.1\.8\b') { $clang = $candidate }
}

if (-not $clang) {
    $directory = Join-Path $env:RUNNER_TEMP "llvm-$version"
    $installer = Join-Path $env:RUNNER_TEMP "LLVM-$version-win64.exe"
    $url = "https://github.com/llvm/llvm-project/releases/download/llvmorg-$version/LLVM-$version-win64.exe"
    Invoke-WebRequest -Uri $url -OutFile $installer
    if ((Get-FileHash -LiteralPath $installer -Algorithm SHA256).Hash -ne $sha256) {
        throw 'LLVM installer SHA256 mismatch'
    }
    $process = Start-Process -FilePath $installer -ArgumentList @('/S', "/D=$directory") -Wait -PassThru
    if ($process.ExitCode -ne 0) { throw "LLVM installer failed: $($process.ExitCode)" }
    $clang = Join-Path $directory 'bin/clang-cl.exe'
}

if (-not (Test-Path -LiteralPath $clang)) { throw 'clang-cl was not installed' }
$reported = (& $clang --version) -join "`n"
if ($LASTEXITCODE -ne 0 -or $reported -notmatch '\b22\.1\.8\b') { throw "Unexpected Clang version: $reported" }
Write-Host $reported
$bin = Split-Path -Parent $clang
$compiler = $clang.Replace('\', '/')
$env:CI_CC = $compiler
$env:CI_CXX = $compiler
"CI_CC=$compiler" >> $env:GITHUB_ENV
"CI_CXX=$compiler" >> $env:GITHUB_ENV
$bin >> $env:GITHUB_PATH

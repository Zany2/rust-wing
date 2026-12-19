# Run after cargo package --no-verify from the repository root 在仓库根目录打包后执行
$ErrorActionPreference = 'Stop'
$metadata = cargo metadata --no-deps --format-version 1 --locked | ConvertFrom-Json
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
$version = ($metadata.packages | Where-Object name -EQ 'rust-wing-core').version
$packages = Join-Path $metadata.target_directory 'package'
$work = New-Item -ItemType Directory -Path (Join-Path $packages ([System.IO.Path]::GetRandomFileName()))

# Only use files shipped in the three archives 只使用三个发布包携带的文件
foreach ($name in 'rust-wing-core', 'rust-wing-axum', 'rust-wing-adapter') {
    $archive = Join-Path $packages "$name-$version.crate"
    tar -xf $archive -C $work.FullName
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
}

# Resolve the unpublished core locally without editing packaged manifests 保持包内清单不变，本地解析尚未发布的核心库
$manifest = Join-Path $work.FullName 'Cargo.toml'
@"
[workspace]
members = ["rust-wing-*"]
resolver = "3"

[patch.crates-io]
rust-wing-core = { path = "rust-wing-core-$version" }
"@ | Set-Content -LiteralPath $manifest -Encoding utf8
Copy-Item -LiteralPath Cargo.lock -Destination $work.FullName
cargo check --workspace --all-features --all-targets --offline --manifest-path $manifest --target-dir $metadata.target_directory
exit $LASTEXITCODE

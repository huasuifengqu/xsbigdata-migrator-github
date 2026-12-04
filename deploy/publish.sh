#!/usr/bin/env bash
# S2-08 发布包构建:Web/Worker/Relay/CLI 与过渡版旧 Relay 分别产出,互不共享进程目录。
# 用法:./deploy/publish.sh [输出目录]
# 产物:输出目录/{web,worker,relay,cli,legacy-relay} + VERSION,并生成同名 .tar.gz。
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
configuration="${CONFIGURATION:-Release}"
version="${VERSION:-$(git -C "$root" rev-parse --short HEAD 2>/dev/null || date -u +%Y%m%d%H%M%S)}"
output="${1:-$root/artifacts/xsbigdata-migrator-$version}"

mkdir -p "$output"
publish() {
    local name="$1" project="$2"
    echo "==> 发布 $name"
    dotnet publish "$root/$project" -c "$configuration" -o "$output/$name" \
        --no-self-contained -p:UseAppHost=false
}

publish web "src/XsBigData.Migrator.Web/XsBigData.Migrator.Web.csproj"
publish worker "src/XsBigData.Migrator.Worker/XsBigData.Migrator.Worker.csproj"
publish relay "src/XsBigData.Migrator.Relay/XsBigData.Migrator.Relay.csproj"
publish cli "src/XsBigData.Migrator.Cli/XsBigData.Migrator.Cli.csproj"
# 过渡版本:旧根应用只以 --relay-only 运行阀门转发逻辑(见 Program.cs)。
publish legacy-relay "XsBigData.Migrator.csproj"

printf '%s\n' "$version" > "$output/VERSION"
cp -a "$root/deploy" "$output/deploy"
cp "$root/deploy/README.md" "$output/README.md"
tar -C "$(dirname "$output")" -czf "$output.tar.gz" "$(basename "$output")"
echo "完成:$output.tar.gz"

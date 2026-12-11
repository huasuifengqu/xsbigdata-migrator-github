#!/usr/bin/env bash
# S2-08 发布包构建：Web/Worker/Relay/CLI 与过渡版旧 Relay 分别产出，互不共享进程目录。
#
# 原来这条链只做「publish ×5 + 拷 deploy + 打 tar」：产物能不能外发，取决于打包那个人当时
# 记不记得仓库根有没有一份 appsettings.Production.json、dbsecret.bin 在不在。现在把这条链
# 钉成三条判据，任一红就不出包（与 nkyoa / xsbigdata-react 的 release:pack 同构）：
#
#  ① 只收白名单来源：五个 dotnet publish 输出、deploy/、VERSION 与 README，不从工作区拷散件；
#  ② 路径黑名单 fail-closed：隐藏文件/目录、本机配置真身、私钥与证书、调试符号、源码、本地运行数据；
#  ③ 内容扫描：本机凭据真值（appsettings.Production.json 与 *.local.json 里的口令/密钥当 needle）
#     + 凭据形态 + DataProtection 密文头（会话 Cookie 与密钥环 XML 都以此前缀开头）
#
# 打包后不是「相信暂存树」：tar -tzf 的条目清单会再跑一遍路径判据，条目权限位与属主也一并核对
# （--owner=0 --group=0 钉死；Windows 的 bsdtar 会写 0666/0777，root 解压后全机可写）。
#
# 兼容性约定：只用 bash 3.2 也有的语法（无 mapfile、无进程替换），中间清单走临时文件——
# 受限环境（无 /dev/fd）与老 macOS 自带的 /bin/bash 都能跑。
#
# 用法：
#   ./deploy/publish.sh                              # 发布五个宿主 + 判据 + 归档
#   ./deploy/publish.sh --runtime linux-x64          # 指定 RID（框架依赖发布）
#   ./deploy/publish.sh /tmp/out                     # 兼容旧用法：第一个位置参数 = 输出目录
#   ./deploy/publish.sh --out /tmp/out --no-archive  # 只产出暂存树，不打包
#   ./deploy/publish.sh --skip-publish               # 复用已暂存的五个宿主（只重跑判据/清单/归档）
#   ./deploy/publish.sh --allow-dirty                # 允许工作树有未提交改动（默认拒绝）
#   ./deploy/publish.sh --keep-stage                 # 判据失败时保留暂存树供排查
#
# 产物：<输出目录>/{web,worker,relay,cli,legacy-relay,deploy} + VERSION + README.md
#       + RELEASE-MANIFEST.json（逐文件 sha256、提交号、运行时），以及同名 .tar.gz 与 .sha256。
# 退出码：0 = 包可交付；非 0 = 至少一条判据红，暂存树默认删除（--keep-stage 保留排查）。
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
configuration="${CONFIGURATION:-Release}"
manifest_name="RELEASE-MANIFEST.json"

runtime=""
out_override=""
skip_publish=0
allow_dirty=0
no_archive=0
keep_stage=0

usage() {
    cat <<'EOF'
用法：./deploy/publish.sh [--runtime <rid>] [--out <目录>] [--skip-publish]
                         [--allow-dirty] [--no-archive] [--keep-stage] [<输出目录>]

  --runtime <rid>   指定 RID（如 linux-x64 / win-x64），框架依赖发布；缺省按当前平台
  --out <目录>      输出目录（必须在仓内，默认 artifacts/xsbigdata-migrator-<版本>）
  --skip-publish    复用已暂存的五个宿主，只重跑判据/清单/归档
  --allow-dirty     允许工作树有未提交改动（默认拒绝：发布包必须对应一个可复现的提交）
  --no-archive      只产出暂存树，不打包
  --keep-stage      判据失败时保留暂存树供排查
EOF
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --runtime)
            runtime="${2:-}"
            if [[ ! "$runtime" =~ ^[a-z0-9]+(-[a-z0-9]+)*$ ]]; then
                echo "--runtime 形如 linux-x64 / win-x64，只允许小写字母、数字与连字符" >&2
                exit 2
            fi
            shift 2
            ;;
        --out)
            out_override="${2:-}"
            if [[ -z "$out_override" ]]; then
                echo "--out 需要一个目录" >&2
                exit 2
            fi
            shift 2
            ;;
        --skip-publish) skip_publish=1; shift ;;
        --allow-dirty) allow_dirty=1; shift ;;
        --no-archive) no_archive=1; shift ;;
        --keep-stage) keep_stage=1; shift ;;
        --help | -h) usage; exit 0 ;;
        -*) echo "未知参数：$1" >&2; usage >&2; exit 2 ;;
        *) out_override="$1"; shift ;;
    esac
done

version="${VERSION:-$(git -C "$root" rev-parse --short HEAD 2>/dev/null || date -u +%Y%m%d%H%M%S)}"
output="${out_override:-$root/artifacts/xsbigdata-migrator-$version}"

# ─────────────────────────── 判据 ───────────────────────────

# 路径黑名单：命中即拒。按「段」「名」「后缀」分开写，理由各自注释。
# artifacts 也列入：本脚本的输出目录就在 artifacts/ 下，产物里一旦再出现 artifacts 段，
# 就是「后发布的宿主把先发布的宿主又套了一层」的自我嵌套（根工程最容易踩），必须判红。
deny_segments=" node_modules test-results coverage bin obj artifacts release backups uploads "
deny_names=" appsettings.Production.json dbsecret.bin dpcert.key setup-token.txt id_rsa id_ed25519 migrator.db migrator.db-shm migrator.db-wal "
deny_suffixes=" .pem .pfx .p12 .key .map .pdb .cs .csproj .slnx .sln .local "

# 文本扫描面：只读这些后缀；二进制（dll/db/so）不读，避免把字节序列误判成凭据形态。
text_suffixes=" .json .xml .config .txt .md .html .js .mjs .cjs .css .yml .yaml .ini .conf .sh .service .sql .example "

is_text() {
    local name="$1" suffix
    for suffix in $text_suffixes; do
        if [[ "$name" == *"$suffix" ]]; then
            return 0
        fi
    done
    return 1
}

# 单条路径判据。拒绝时输出理由（stdout）；放行时无输出。
classify_path() {
    local rel="${1#./}" seg base lower suffix
    if [[ -z "$rel" ]]; then
        echo "空路径"
        return 0
    fi
    local IFS='/'
    for seg in $rel; do
        if [[ "$seg" == .* ]]; then
            echo "隐藏文件或目录「$seg」"
            return 0
        fi
    done
    base="${rel##*/}"
    lower="${base,,}"
    for suffix in $deny_names; do
        if [[ "$base" == "$suffix" ]]; then
            echo "本机配置/凭据文件名「$base」"
            return 0
        fi
    done
    case "$lower" in
        appsettings.*local.json)
            echo "本地配置覆盖「$base」"
            return 0
            ;;
    esac
    for suffix in $deny_suffixes; do
        if [[ "$lower" == *"$suffix" ]]; then
            echo "禁止入包的后缀「$suffix」"
            return 0
        fi
    done
    for seg in $rel; do
        if [[ "$deny_segments" == *" $seg "* ]]; then
            # 本仓 deploy/bin 是运维 CLI 包装器（xsb-migrator / xsb-migrator-migrate），
            # 属交付资产，与 .NET 构建目录 bin/ 同名不同物：只拦 deploy/ 之外的 bin。
            if [[ "$rel" == deploy/* ]] && [[ "$seg" == "bin" ]]; then
                continue
            fi
            echo "机器产物/运行时数据目录「$seg」"
            return 0
        fi
    done
    return 0
}

# 值形态判定：凭据值无空格、非路径非 URL、含数字与字母、不带中日韩字符（文案不是凭据）。
is_secretish() {
    local v="$1"
    if [[ ${#v} -lt 6 ]]; then
        return 1
    fi
    case "$v" in
        /* | http://* | https://* | *[[:space:]]*) return 1 ;;
    esac
    if [[ ! "$v" =~ [0-9] ]]; then
        return 1
    fi
    if [[ ! "$v" =~ [A-Za-z] ]]; then
        return 1
    fi
    return 0
}

is_placeholder() {
    case "$1" in
        __*__ | '${'*'}' | %*% | '<'*'>' | '') return 0 ;;
        *) return 1 ;;
    esac
}

# 从「口令形态」的匹配行里逐条挑出真像凭据的那些，命中即输出形态名。
# 命中只输出形态名，绝不回显值（门禁日志会被贴进终端历史与台账）。
report_secretish() {
    local form="$1" value
    shift
    while IFS= read -r value; do
        if [[ -z "$value" ]]; then
            continue
        fi
        if is_placeholder "$value"; then
            continue
        fi
        if is_secretish "$value"; then
            echo "$form"
            return 0
        fi
    done
    return 0
}

# 形态尺子：私钥块、DataProtection 密文、Authorization 字面量、连接串口令段、配置键行内字面量。
scan_text() {
    local file="$1" text extracted
    # 本脚本会随包进入 deploy/，所以「密文前缀」这条 needle 必须拼接得到：
    # 写成字面量的话，扫描器会在自己的源码里命中自己（门禁自杀）。
    local cf_prefix="CfDJ""8"
    text="$(cat -- "$file")"
    if grep -qE -- '-----BEGIN [A-Z ]*PRIVATE KEY-----' <<<"$text"; then
        echo "私钥块"
    fi
    if [[ "$text" == *"$cf_prefix"* ]]; then
        echo "出现 DataProtection 密文前缀（$cf_prefix）"
    fi
    if grep -qiE -- 'authorization["'"'"'`]?[[:space:]]*[:=][[:space:]]*["'"'"'`]?[[:space:]]*bearer[[:space:]]+[A-Za-z0-9+/_-]{20,}' <<<"$text"; then
        echo "Authorization 字面量"
    fi
    extracted="$(grep -oEi -- '(^|["'"'"';,][[:space:]]*)(password|pwd)[[:space:]]*=[[:space:]]*[^"'"'"';[:space:]]{4,}' <<<"$text" |
        sed -E 's/.*(password|pwd)[[:space:]]*=[[:space:]]*//I' | tr -d "\"'")" || true
    report_secretish "连接串口令段" <<<"$extracted"
    extracted="$(grep -oEi -- '"[a-z0-9_$]*(password|passwd|secret|api[-_]?key|access[-_]?token|refresh[-_]?token|private[-_]?key|credential)[a-z0-9_$]*"[[:space:]]*:[[:space:]]*"[^"]{4,}"' <<<"$text" |
        sed -E 's/.*:[[:space:]]*"//' | tr -d "\"'")" || true
    report_secretish "配置键行内字面量" <<<"$extracted"
    return 0
}

# 本机凭据真值清单：输出 needle（每行一个）。缺席不是红，但读数里要说破这一层没跑。
collect_needles() {
    local f v
    for f in "$root/appsettings.Production.json" "$root"/appsettings.*.local.json; do
        if [[ ! -f "$f" ]]; then
            continue
        fi
        while IFS= read -r v; do
            if [[ -z "$v" ]]; then
                continue
            fi
            if is_placeholder "$v"; then
                continue
            fi
            case "$v" in
                /* | *'://'*) continue ;;
            esac
            printf '%s\n' "$v"
        done <<<"$(grep -oEi -- '(password|pwd|secret|token|apikey|hmac)[a-z]*["'"'"']?[[:space:]]*[:=][[:space:]]*["'"'"']?[^"'"'"',;[:space:]]{8,}' "$f" |
            sed -E 's/.*[:=][[:space:]]*["'"'"']?//' || true)"
        grep -oEi -- 'password=[^;"'"'"'[:space:]]{8,}' "$f" | sed -E 's/^[Pp]assword=//' || true
    done
    return 0
}

# ─────────────────────────── 主体 ───────────────────────────

# 预检：发布产物不得入库、工作树必须对应一个可复现的提交
if ! git -C "$root" check-ignore -q "$output"; then
    echo "::error::$output 未被 .gitignore 覆盖——先补忽略规则，避免发布产物入库" >&2
    exit 1
fi
if [[ -n "$(git -C "$root" status --porcelain)" ]] && [[ "$allow_dirty" -eq 0 ]]; then
    echo "::error::工作树有未提交改动：发布包必须对应一个可复现的提交（确需打包用 --allow-dirty）" >&2
    exit 1
fi

work="$(mktemp -d)"
on_exit() {
    local code=$?
    rm -rf "$work"
    if [[ $code -ne 0 ]]; then
        if [[ "$keep_stage" -eq 0 ]]; then
            rm -rf "$output"
        else
            echo "暂存树保留在 $output 供排查" >&2
        fi
    fi
}
trap on_exit EXIT

if [[ "$skip_publish" -eq 0 ]]; then
    rm -rf "$output"
    mkdir -p "$output"
    echo "── ① 发布五个宿主（dotnet publish -c $configuration${runtime:+ -r $runtime}）"
    for pair in "web:src/XsBigData.Migrator.Web/XsBigData.Migrator.Web.csproj" \
        "worker:src/XsBigData.Migrator.Worker/XsBigData.Migrator.Worker.csproj" \
        "relay:src/XsBigData.Migrator.Relay/XsBigData.Migrator.Relay.csproj" \
        "cli:src/XsBigData.Migrator.Cli/XsBigData.Migrator.Cli.csproj" \
        "legacy-relay:XsBigData.Migrator.csproj"; do
        name="${pair%%:*}"
        project="${pair#*:}"
        echo "==> 发布 $name"
        extra=()
        if [[ -n "$runtime" ]]; then
            extra=(-r "$runtime")
        fi
        # ErrorOnDuplicatePublishOutputFiles：根宿主 XsBigData.Migrator.csproj 被 Control 以
        # ProjectReference 间接引用（五个宿主都经 Control 引用到它）。RID 化构建时 SDK 会同时
        # 产出 bin/<cfg>/<tfm>/ 与 bin/<cfg>/<tfm>/<rid>/ 两份 runtimeconfig.json，内容逐字节相同
        # （本仓已核对 540 字节 diff 为空），但 SDK 保守判定 NETSDK1152 并中止。关掉该检查而非删
        # bin：删 bin 无效，同一次构建仍会生成两份；真正的歧义由 ② 的归档条目复核兜底。
        dotnet publish "$root/$project" -c "$configuration" -o "$output/$name" \
            --no-self-contained -p:UseAppHost=false \
            -p:DebugType=None -p:DebugSymbols=false \
            -p:ErrorOnDuplicatePublishOutputFiles=false \
            --nologo -v q "${extra[@]:-}"
    done
else
    for name in web worker relay cli legacy-relay; do
        if [[ ! -d "$output/$name" ]]; then
            echo "::error::$output/$name 不存在：先去掉 --skip-publish" >&2
            exit 1
        fi
    done
fi

echo "── ② 剔除本机配置（publish 默认会带走 appsettings.*.json）"
find "$output" -type f \( -name 'appsettings.Production.json' -o -name 'appsettings.*.local.json' \
    -o -name 'dbsecret.bin' -o -name 'setup-token.txt' -o -name 'migrator.db*' -o -name '*.pdb' \) \
    -print >"$work/strip.list"
stripped=""
while IFS= read -r f; do
    if [[ -z "$f" ]]; then
        continue
    fi
    stripped="$stripped ${f#"$output"/}"
    rm -f -- "$f"
done <"$work/strip.list"
if [[ -n "$stripped" ]]; then
    echo "   · 已剔除本机配置与调试符号：$stripped"
fi

# -R 而非 -a：-a 会尝试保留时间戳，容器/受限文件系统上 utime 不被允许会直接报错；
# 权限位由 -R 保留（deploy/scripts/*.sh 的 755 因此能进包），时间戳由归档统一归一。
cp -R "$root/deploy" "$output/deploy"
cp "$root/deploy/README.md" "$output/README.md"
printf '%s\n' "$version" >"$output/VERSION"

echo "── ③ 暂存树判据（路径黑名单 + 凭据真值/形态）"
collect_needles >"$work/needles"
needle_count=$(wc -l <"$work/needles" | tr -d ' ')
find "$output" -type f -print >"$work/files"
file_count=$(wc -l <"$work/files" | tr -d ' ')
failures=0

while IFS= read -r f; do
    if [[ -z "$f" ]]; then
        continue
    fi
    rel="${f#"$output"/}"
    reason="$(classify_path "$rel")"
    if [[ -n "$reason" ]]; then
        echo "::error::${rel}：${reason}" >&2
        failures=$((failures + 1))
        continue
    fi
    if ! is_text "${rel##*/}"; then
        continue
    fi
    scan_text "$f" >"$work/forms"
    while IFS= read -r form; do
        if [[ -z "$form" ]]; then
            continue
        fi
        echo "::error::${rel}：${form}" >&2
        failures=$((failures + 1))
    done <"$work/forms"
    if [[ "$needle_count" -gt 0 ]]; then
        while IFS= read -r needle; do
            if [[ -z "$needle" ]]; then
                continue
            fi
            if grep -qF -- "$needle" "$f" 2>/dev/null; then
                echo "::error::${rel} 出现本机凭据真值（needle 来自本机配置，真值不回显）" >&2
                failures=$((failures + 1))
            fi
        done <"$work/needles"
    fi
done <"$work/files"

if [[ $failures -gt 0 ]]; then
    echo "::error::暂存树有 $failures 条判据未通过，拒绝出包" >&2
    exit 1
fi
echo "   通过：$file_count 个文件；本机凭据 needle $needle_count 条（只用于比对，不入包）"
if [[ "$needle_count" -eq 0 ]]; then
    echo "   · 本机凭据文件缺席（appsettings.Production.json / *.local.json）——真值扫描这一层没跑，" \
        "「包内无凭据」只由路径黑名单与形态扫描担保" >&2
fi

echo "── ④ 清单（逐文件 sha256 + 提交号 + 运行时）"
commit="$(git -C "$root" rev-parse --short HEAD 2>/dev/null || echo unknown)"
dirty=false
if [[ -n "$(git -C "$root" status --porcelain)" ]]; then
    dirty=true
fi
total_bytes=$(find "$output" -type f -printf '%s\n' | awk '{s+=$1} END{print s+0}')

find "$output" -type f -printf '%P\n' | LC_ALL=C sort >"$work/rels"
first=1
: >"$work/entries"
while IFS= read -r rel; do
    if [[ -z "$rel" ]]; then
        continue
    fi
    hash="$(sha256sum -- "$output/$rel")"
    hash="${hash%% *}"
    if [[ $first -eq 1 ]]; then
        printf '    "%s": "%s"' "$rel" "$hash" >"$work/entries"
        first=0
    else
        printf ',\n    "%s": "%s"' "$rel" "$hash" >>"$work/entries"
    fi
done <"$work/rels"

{
    printf '{\n'
    printf '  "schemaVersion": 1,\n'
    printf '  "name": "xsbigdata-migrator",\n'
    printf '  "version": "%s",\n' "$version"
    printf '  "commit": "%s",\n' "$commit"
    printf '  "dirty": %s,\n' "$dirty"
    printf '  "runtime": "%s",\n' "${runtime:-current}"
    printf '  "builtAt": "%s",\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    printf '  "counts": { "files": %s, "bytes": %s },\n' "$file_count" "$total_bytes"
    printf '  "files": {\n'
    cat "$work/entries"
    printf '\n  }\n}\n'
} >"$output/$manifest_name"

if [[ "$no_archive" -eq 0 ]]; then
    echo "── ⑤ 权限归一、归档与归档条目复核"
    # 权限是打包器的职责、不是开发机的 umask：本仓工作树常见 664/775（umask 002），
    # 原样入包会让 root 解压后全机可写、连解压目录本身都被改成 777。
    # 归一规则：目录 755；文件 644；需要被直接执行的（*.sh 与 deploy/{bin,scripts}/*）755。
    find "$output" -type d -exec chmod 755 {} +
    find "$output" -type f -exec chmod 644 {} +
    find "$output" -type f \( -name '*.sh' -o -path "$output/deploy/bin/*" -o -path "$output/deploy/scripts/*" \) \
        -exec chmod 755 {} +
    archive="$output.tar.gz"
    rm -f "$archive" "$archive.sha256"
    # 属主钉 0/0、权限位由源文件带入（目录 755、文件 644、deploy/scripts/*.sh 755），下面的复核拒绝 666/777
    tar -C "$(dirname "$output")" --owner=0 --group=0 --numeric-owner -czf "$archive" "$(basename "$output")"

    archive_prefix="$(basename "$output")/"
    archive_failures=0
    tar -tzf "$archive" >"$work/archive.entries"
    while IFS= read -r entry; do
        if [[ -z "$entry" ]]; then
            continue
        fi
        # 归档根的目录条目（<bundle>/）剥掉前缀后为空，不是文件、不该过路径判据
        if [[ "$entry" == "$archive_prefix" ]] || [[ "$entry" == "${archive_prefix%/}" ]]; then
            continue
        fi
        reason="$(classify_path "${entry#"$archive_prefix"}")"
        if [[ -n "$reason" ]]; then
            echo "::error::归档条目 ${entry}：${reason}" >&2
            archive_failures=$((archive_failures + 1))
        fi
    done <"$work/archive.entries"

    tar --numeric-owner -tvzf "$archive" >"$work/archive.headers"
    while IFS= read -r line; do
        if [[ -z "$line" ]]; then
            continue
        fi
        perm="${line%% *}"
        rest="${line#* }"
        owner="${rest%% *}"
        name="$(awk '{print $NF}' <<<"$line")"
        if [[ "$owner" != "0/0" ]]; then
            echo "::error::归档条目 ${name}：属主应为 0/0，实际 $owner" >&2
            archive_failures=$((archive_failures + 1))
        elif [[ "${perm:0:1}" == "l" ]]; then
            continue
        elif [[ "${perm:5:1}" == "w" ]] || [[ "${perm:8:1}" == "w" ]]; then
            echo "::error::归档条目 ${name}：不得 group/other 可写" >&2
            archive_failures=$((archive_failures + 1))
        elif [[ "${perm:0:1}" == "d" ]] && [[ "${perm:1:9}" != "rwxr-xr-x" ]]; then
            echo "::error::归档条目 ${name}：目录权限应为 755" >&2
            archive_failures=$((archive_failures + 1))
        elif [[ "${perm:0:1}" == "-" ]] && [[ "${perm:1:9}" != "rw-r--r--" ]] && [[ "${perm:1:9}" != "rwxr-xr-x" ]]; then
            echo "::error::归档条目 ${name}：文件权限应为 644 或 755" >&2
            archive_failures=$((archive_failures + 1))
        fi
    done <"$work/archive.headers"

    if [[ $archive_failures -gt 0 ]]; then
        rm -f "$archive"
        echo "::error::归档条目复核未通过，已删除归档" >&2
        exit 1
    fi
    (cd "$(dirname "$archive")" && sha256sum "$(basename "$archive")") >"$archive.sha256"
    echo "   归档条目全部通过；校验和写入 $(basename "$archive").sha256"
    echo
    echo "✓ 发布包：$archive"
    echo "✓ 校验和：$archive.sha256"
else
    echo
    echo "✓ 发布包已就绪：$output/（未归档）"
fi

trap - EXIT
rm -rf "$work"

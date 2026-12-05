#!/usr/bin/env bash
# S2-08 安装/切换发布版本(需 root):
#   sudo ./deploy/install.sh <发布包目录> [发布名]
# 只安装文件、服务用户与 systemd 单元;环境文件仅在不存在时从样例复制,绝不覆盖已有密钥。
set -euo pipefail

bundle="${1:?用法: install.sh <发布包目录> [发布名]}"
release="${2:-$(basename "$(cd "$bundle" && pwd)")}"
[[ $EUID -eq 0 ]] || { echo "需要 root 执行" >&2; exit 1; }
[[ -f "$bundle/VERSION" ]] || { echo "发布包缺少 VERSION:$bundle" >&2; exit 1; }

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
for entry in xsb-migrator xsb-migrator-migrate verify-isolation.sh; do
    [[ -f "$here/scripts/$entry" ]] || { echo "发布包缺少 CLI 入口 $entry" >&2; exit 1; }
done
install_root=/opt/xsbigdata-migrator
etc_root=/etc/xsbigdata-migrator
state_root=/var/lib/xsbigdata-migrator

for user in xsb-web xsb-etl xsb-relay xsb-legacy-relay; do
    if ! id "$user" >/dev/null 2>&1; then
        useradd --system --user-group --no-create-home --home-dir /nonexistent --shell /usr/sbin/nologin "$user"
    fi
done

install -d -m 0755 "$install_root/releases"
rm -rf "$install_root/releases/$release"
cp -a "$bundle" "$install_root/releases/$release"
ln -sfn "$install_root/releases/$release" "$install_root/current.new"
mv -Tf "$install_root/current.new" "$install_root/current"
install -m 0644 "$here/README.md" "$install_root/README.md"

install -d -m 0750 "$etc_root"
for unit in "$here"/systemd/*.service; do
    install -m 0644 "$unit" "/etc/systemd/system/$(basename "$unit")"
done

for name in web worker relay legacy-relay cli migrate; do
    target="$etc_root/$name.env"
    if [[ ! -e "$target" ]]; then
        install -m 0600 "$here/env/$name.env.example" "$target"
        echo "已生成 $target(请填写连接串与口令后使用)"
    else
        chmod 0600 "$target"
    fi
done

install -m 0755 "$here/scripts/xsb-migrator" /usr/local/bin/xsb-migrator
install -m 0755 "$here/scripts/xsb-migrator-migrate" /usr/local/bin/xsb-migrator-migrate
install -m 0755 "$here/scripts/verify-isolation.sh" /usr/local/bin/xsb-migrator-verify-isolation

# Web 的 Data Protection 密钥目录:只允许服务账户访问,权限过宽时 Web 会拒绝启动。
install -d -m 0700 -o xsb-web -g xsb-web "$state_root/web" "$state_root/web/keys"

systemctl daemon-reload
echo "已安装 release $release。"
echo "下一步:"
echo "  1) 编辑 $etc_root/*.env 填入实际身份与口令"
echo "  2) sudo xsb-migrator-migrate migrate"
echo "  3) sudo systemctl enable --now xsbigdata-migrator-web xsbigdata-migrator-worker xsbigdata-migrator-relay"

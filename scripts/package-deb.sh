#!/usr/bin/env bash
# Builds the Debian packages taipe-server, taipe-collector and taipe for one
# architecture from the executables taipe, taipe-server and taipe-collector in
# BINDIR, into OUTDIR. With SOURCE_DATE_EPOCH set, the same inputs give the
# same bytes.
set -euo pipefail

usage() {
	echo "usage: ${0##*/} BINDIR amd64|arm64 OUTDIR" >&2
	exit 2
}

[[ $# -eq 3 && ($2 == amd64 || $2 == arm64) && -d $3 ]] || usage
bindir=$1 arch=$2 outdir=$3
for bin in taipe taipe-server taipe-collector; do
	[[ -x $bindir/$bin ]] || {
		echo "${0##*/}: no executable $bindir/$bin" >&2
		exit 2
	}
done

repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
units=$repo/packaging/systemd
debian=$repo/packaging/debian

read -r tag _ <"$repo/VERSION"
if [[ $tag == unreleased ]]; then
	version=0~unreleased
else
	version=${tag#v}
	version=${version//-/\~}
fi

umask 022
export LC_ALL=C
stage=$(mktemp -d)
trap 'rm -rf "$stage"' EXIT

package() {
	local name=$1 root=$stage/$1 script
	install -d "$root/DEBIAN"
	{
		cat "$debian/$name/control"
		printf 'Version: %s\nArchitecture: %s\n' "$version" "$arch"
	} >"$root/DEBIAN/control"
	if [[ -e $debian/$name/conffiles ]]; then
		install -m 0644 "$debian/$name/conffiles" "$root/DEBIAN/conffiles"
	fi
	for script in postinst prerm postrm; do
		if [[ -e $debian/$name/$script ]]; then
			install -m 0755 "$debian/$name/$script" "$root/DEBIAN/$script"
		fi
	done
}

files() {
	local root=$stage/$1 mode=$2 dir=$3
	shift 3
	install -d "$root$dir"
	install -m "$mode" "$@" "$root$dir"
}

package taipe-server
files taipe-server 0755 /usr/bin "$bindir/taipe-server"
files taipe-server 0644 /usr/lib/systemd/system \
	"$units"/taipe-{ingest,query,admin,backup,metrics,restore-admin,restore-backup}.socket \
	"$units"/taipe-server.service "$units"/taipe-server-restore.service
files taipe-server 0644 /etc/taipe "$units/server.toml"
files taipe-server 0644 /usr/share/taipe "$repo/crates/taipe-redact/rules.toml"

package taipe-collector
files taipe-collector 0755 /usr/bin "$bindir/taipe-collector"
files taipe-collector 0644 /usr/lib/systemd/system "$units/taipe-collector.service"
files taipe-collector 0644 /usr/lib/sysusers.d "$units/sysusers.d/taipe-collector.conf"
files taipe-collector 0644 /usr/lib/tmpfiles.d "$units/tmpfiles.d/taipe-collector.conf"
files taipe-collector 0644 /etc/taipe "$units/collector.toml"
files taipe-collector 0644 /usr/share/doc/taipe-collector/examples "$units/srv-taipe-roots-claude.mount"

package taipe
files taipe 0755 /usr/bin "$bindir/taipe"

# xz's multi-threaded output differs from its single-threaded output (xz(1),
# --block-size), and dpkg-deb takes its thread count from the machine's cores.
for name in taipe-server taipe-collector taipe; do
	dpkg-deb --root-owner-group -Zxz -z6 --threads-max=1 --build "$stage/$name" "$outdir/${name}_$arch.deb"
done

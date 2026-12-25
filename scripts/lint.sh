#!/usr/bin/env bash
# Lints the shell scripts under scripts/ and packaging/, the workflows and the
# systemd units, printing one line per check; exits 1 if any fails.
set -euo pipefail

repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$repo"
failed=0

check() {
	local what=$1
	shift
	if "$@"; then
		echo "ok    $what"
	else
		echo "FAIL  $what"
		failed=1
	fi
}

verify_unit() {
	local out
	# Without root, systemd-analyze cannot read /etc/systemd, and the unit's
	# executable is not installed here; neither is about the unit.
	out=$(systemd-analyze verify --man=no "$1" 2>&1 |
		grep -v -e ': Permission denied$' -e ' is not executable: No such file or directory$' -e '^$' || true)
	[[ -z $out ]] || {
		printf '%s\n' "$out"
		return 1
	}
}

shell_scripts() {
	local file first
	printf '%s\0' scripts/*.sh
	while IFS= read -r -d '' file; do
		first=
		IFS= read -r first <"$file" || true
		if [[ $first =~ ^#!.*[/[:space:]](ba|da)?sh([[:space:]]|$) ]]; then
			printf '%s\0' "$file"
		fi
	done < <(find scripts packaging -type f -print0)
}

mapfile -d '' -t shells < <(shell_scripts | sort -zu)

check "shellcheck -S warning on ${#shells[@]} scripts" shellcheck -S warning "${shells[@]}"
# A printer flag turns off .editorconfig, whose [*] section would indent a
# script without the .sh suffix with spaces.
check "shfmt -d -i 0 on ${#shells[@]} scripts" shfmt -d -i 0 "${shells[@]}"
# actionlint 1.7.12 does not know the runner labels of 2026.
check actionlint actionlint -ignore 'label "ubuntu-26\.04(-arm)?" is unknown'

while IFS= read -r -d '' unit; do
	check "systemd-analyze verify $unit" verify_unit "$unit"
done < <(find packaging -type f \( -name '*.service' -o -name '*.socket' -o -name '*.mount' \
	-o -name '*.automount' -o -name '*.swap' -o -name '*.target' -o -name '*.path' \
	-o -name '*.timer' -o -name '*.slice' \) -print0 | sort -z)

exit "$failed"

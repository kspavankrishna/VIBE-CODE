#!/usr/bin/env bash
# Capture the systemd side of a NixOS system as one plain text file that
# SwitchImpactPlanner.nix can read with readCapture.
#
#   ./CaptureSwitchState.sh ./result > new.capture             a built toplevel
#   ssh host 'bash -s -- --live' < CaptureSwitchState.sh > old.capture
#
# Read only. Needs bash, find and sort, plus systemctl for --live. Every block
# starts with a line beginning with "@". Every content line is prefixed with
# "|", so unit text can never be mistaken for a header.
set -euo pipefail
export LC_ALL=C

die() { printf 'CaptureSwitchState: %s\n' "$*" >&2; exit 1; }

live=0
toplevel=
while (($#)); do
  case $1 in
    --live) live=1 ;;
    -h | --help)
      printf 'usage: CaptureSwitchState.sh [--live] [TOPLEVEL]\n'
      exit 0
      ;;
    -*) die "unknown option $1" ;;
    *)
      [[ -z $toplevel ]] || die "more than one toplevel given"
      toplevel=$1
      ;;
  esac
  shift
done
if [[ -z $toplevel ]]; then
  ((live)) || die "give a toplevel path, or --live to read the running system"
  toplevel=/run/current-system
fi

units=$toplevel/etc/systemd/system
[[ -d $units ]] || die "$units is not a directory, is $toplevel a NixOS toplevel?"

# Print a file with every line prefixed. Uses builtins only: a capture touches
# several hundred files and forking for each one is what makes this slow.
emit_file() {
  local lines=()
  mapfile -t lines < "$1" || die "cannot read $1"
  ((${#lines[@]} == 0)) || printf '|%s\n' "${lines[@]}"
}

is_unit_name() {
  [[ $1 =~ \.(service|socket|device|mount|automount|swap|target|path|timer|slice|scope)$ ]]
}

printf 'nixos-switch-capture 1\n'
printf '@toplevel %s\n' "$(readlink -f "$toplevel")"
printf '@systemd %s\n' "$(readlink -f "$toplevel/systemd" 2> /dev/null || true)"
printf '@systemconf %s\n' "$(readlink -f "$toplevel/etc/systemd/system.conf" 2> /dev/null || true)"

if [[ -e $toplevel/init-interface-version ]]; then
  printf '@interface\n'
  emit_file "$toplevel/init-interface-version"
fi
if [[ -e $toplevel/switch-inhibitors ]]; then
  printf '@inhibitors\n'
  emit_file "$toplevel/switch-inhibitors"
fi
if [[ -e $toplevel/etc/fstab ]]; then
  printf '@fstab\n'
  emit_file "$toplevel/etc/fstab"
fi

# Whether a reboot is pending depends on what was booted, not on what was last
# switched to, so a live capture prefers the booted generation.
boot=$toplevel/boot.json
if ((live)) && [[ -e /run/booted-system/boot.json ]]; then
  boot=/run/booted-system/boot.json
fi
if [[ -e $boot ]]; then
  printf '@boot\n'
  emit_file "$boot"
fi

while IFS=$'\t' read -r name target; do
  path=$units/$name
  if [[ -d $path ]]; then
    case $name in
      *.d)
        for conf in "$path"/*.conf; do
          # A masked drop-in is recorded, a dangling one is not there at all.
          if [[ $conf -ef /dev/null ]]; then
            printf '@maskeddropin %s %s\n' "${name%.d}" "${conf##*/}"
          elif [[ -f $conf ]]; then
            printf '@dropin %s %s\n' "${name%.d}" "${conf##*/}"
            emit_file "$conf"
          fi
        done
        ;;
      *.wants | *.requires | *.upholds)
        for link in "$path"/*; do
          [[ -L $link || -e $link ]] || continue
          printf '@edge %s %s %s\n' "${name##*.}" "${name%.*}" "${link##*/}"
        done
        ;;
    esac
    continue
  fi
  is_unit_name "$name" || continue
  if [[ $path -ef /dev/null ]]; then
    printf '@masked %s\n' "$name"
  elif [[ -f $path ]]; then
    # A link to a sibling is an alias. systemd loads both names as one unit.
    if [[ -n $target && $target != */* && $target != "$name" ]]; then
      printf '@alias %s %s\n' "$name" "$target"
    fi
    printf '@unit %s\n' "$name"
    emit_file "$path"
  fi
done < <(find "$units/" -mindepth 1 -maxdepth 1 -printf '%f\t%l\n' | sort)

if ((live)); then
  command -v systemctl > /dev/null || die "--live needs systemctl"
  states=$(systemctl list-units --all --plain --no-legend --no-pager --full) ||
    die "systemctl list-units failed, refusing to write a capture without unit states"
  printf '@live\n'
  while read -r unit _load active _rest; do
    [[ -z $unit ]] || printf '@active %s %s\n' "$unit" "$active"
  done <<< "$states"
fi
printf '@end\n'

#!/usr/bin/env bash
# Writes databases with released versions of BLite and checks that the current source opens them.
# Usage: run.sh [version...]   without versions: every stable release from OLDEST on NuGet.
# See README.md.
set -euo pipefail

OLDEST=4.1.3 # 4.1.3 changed how int ids are stored: it does not find those of earlier releases either

project="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/BLite.Compat.csproj"
work="$(mktemp -d "${TMPDIR:-/tmp}/blite-compat.XXXXXX")"
trap 'rm -rf "$work"' EXIT
export project work

if [ $# -gt 0 ]; then
  versions=("$@")
else
  index="$(curl -fsSL --retry 3 https://api.nuget.org/v3-flatcontainer/blite/index.json)"
  versions=()
  while read -r version; do versions+=("$version"); done < <(
    { echo "$OLDEST"; grep -oE '"[0-9]+\.[0-9]+\.[0-9]+"' <<< "$index" | tr -d '"'; } |
      sort -uV | sed -n "/^${OLDEST//./\\.}\$/,\$p")
  [ ${#versions[@]} -gt 1 ] || { echo "No releases found on NuGet"; exit 1; }
fi

echo "Building the current source"
dotnet build "$project" -c Release -v quiet -nologo -clp:ErrorsOnly -o "$work/current"

# Builds the project against release $1 and has it write its databases, then read them back.
# Some releases now and then fail at either by themselves: they are given three attempts.
write() {
  local version=$1 dir="$work/releases/$1" databases="$work/databases/$1"
  mkdir -p "$dir"
  if ! dotnet build "$project" -c Release -v quiet -nologo -p:BLiteVersion="$version" \
         -p:BaseIntermediateOutputPath="$dir/obj/" -o "$dir/bin" > "$dir/log" 2>&1; then
    echo "The project does not build with BLite $version:"
    tail -n 30 "$dir/log"
    return 1
  fi
  for attempt in 1 2 3; do
    rm -rf "$databases"
    if { dotnet "$dir/bin/BLite.Compat.dll" write "$databases" &&
         dotnet "$dir/bin/BLite.Compat.dll" read-back "$databases"; } > "$dir/log" 2>&1; then
      cat "$dir/log"
      return 0
    fi
    echo "$version failed to write its own databases or to read them back (attempt $attempt): $(grep -m1 '^Unhandled exception' "$dir/log" || true)"
  done
  tail -n 30 "$dir/log"
  return 1
}
export -f write

echo "Writing databases with ${#versions[@]} releases, ${versions[0]} to ${versions[${#versions[@]}-1]}"
printf '%s\n' "${versions[@]}" | xargs -P "${JOBS:-4}" -I{} bash -c 'write {}' 2>&1

dotnet "$work/current/BLite.Compat.dll" write "$work/databases/current"
dotnet "$work/current/BLite.Compat.dll" read-back "$work/databases/current"
dotnet "$work/current/BLite.Compat.dll" check "$work/databases"

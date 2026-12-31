#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
suite=all
if [[ "${1:-}" == "--ci-suite" ]]; then
  [[ "${GITHUB_ACTIONS:-}" == "true" && -n "${GITHUB_OUTPUT:-}" ]] || exit 2
  suite="${2:-}"
  [[ "$suite" == "admission" || "$suite" == "remaining" ]] || exit 2
  shift 2
fi
python3 -B "$repo_root/scripts/check_tla_models.py" --repo "$repo_root" "$@"
models_dir="$repo_root/formal/models"
cache_dir="$repo_root/.cache"
cached_jar="$cache_dir/tla2tools.jar"
local_plugin_jar="$repo_root/.agents/plugins/pstack/.tools/tla2tools.jar"
download_url="https://github.com/tlaplus/tlaplus/releases/download/v1.8.0/tla2tools.jar"

if [[ "$suite" != "all" ]]; then
  mkdir -p "$cache_dir"
  bash "$repo_root/scripts/verified-tla.sh" "$cached_jar"
  tla_jar="$cached_jar"
elif [[ -n "${TLA2TOOLS:-}" && -f "${TLA2TOOLS}" ]]; then
  tla_jar="$TLA2TOOLS"
elif [[ -f "$local_plugin_jar" ]]; then
  tla_jar="$local_plugin_jar"
elif [[ -f "$cached_jar" ]]; then
  tla_jar="$cached_jar"
else
  mkdir -p "$cache_dir"
  curl -fsSL "$download_url" -o "$cached_jar"
  tla_jar="$cached_jar"
fi

if [[ -n "${JAVA:-}" && -x "${JAVA}" ]]; then
  java_cmd="$JAVA"
elif [[ -n "${JAVA_HOME:-}" && -x "${JAVA_HOME}/bin/java" ]]; then
  java_cmd="${JAVA_HOME}/bin/java"
else
  java_cmd="java"
fi

cd "$models_dir"
scratch="${MALL_VERIFY_BUILD_ROOT:-$repo_root}/target/tlc"
mkdir -p "$scratch"
completed=()
for config in *.cfg; do
  [[ -f "$config" ]] || { echo "No TLA+ model configurations in $models_dir" >&2; exit 1; }
  if [[ "$suite" == "admission" && "$config" != "SeckillAdmission.cfg" ]]; then continue; fi
  if [[ "$suite" == "remaining" && "$config" == "SeckillAdmission.cfg" ]]; then continue; fi
  model="${config%.cfg}"
  meta_dir="$(mktemp -d "$scratch/$model.XXXXXXXX")"
  echo "Verifying TLA+ model: $model"
  set +e
  "$java_cmd" -XX:+UseParallelGC -cp "$tla_jar" tlc2.TLC -workers auto -cleanup -metadir "$meta_dir" -config "${model}.cfg" "${model}.tla"
  rc=$?
  set -e
  rm -rf "$meta_dir"
  if [[ $rc -ne 0 ]]; then
    exit $rc
  fi
  completed+=("$config")
done
if [[ "$suite" != "all" ]]; then
  [[ "${#completed[@]}" -gt 0 ]] || exit 1
  for file in "${completed[@]}"; do
    [[ "$file" =~ ^[a-zA-Z0-9_]+\.cfg$ ]] || exit 1
  done
  (
    IFS=,
    printf 'revision=%s\nfiles=%s\n' "$(git rev-parse HEAD)" "${completed[*]}"
  ) >> "$GITHUB_OUTPUT"
fi

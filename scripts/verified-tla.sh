set -euo pipefail

jar="${1:?missing destination}"
digest=31fe0a81bb10c68f42b1a3fbfb9b3134122e866bfe6191869291b4d41a55191c
if [[ ! -f "$jar" ]]; then
  if ! curl -fsSL --retry 3 -H 'Accept: application/octet-stream' \
      https://api.github.com/repos/tlaplus/tlaplus/releases/assets/978605354 -o "$jar"; then
    curl -fsSL --retry 3 https://github.com/tlaplus/tlaplus/releases/download/v1.8.0/tla2tools.jar -o "$jar"
  fi
fi
printf '%s  %s\n' "$digest" "$jar" | sha256sum --check

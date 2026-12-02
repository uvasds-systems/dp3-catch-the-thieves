#!/usr/bin/env bash
# Downloads the DP3 starter files from the course gist into consumer/.
# If already inside a consumer/ directory, saves there.
# Usage: curl -fsSL https://uvasds.sh/cons.sh | bash
set -euo pipefail

if [[ "$(basename "$PWD")" != "consumer" ]]; then
  mkdir -p consumer
  cd consumer
fi

GIST="https://gist.githubusercontent.com/nmagee/0bdafd0dd4147a039ef47d09a8ef27cc/raw"
FILES="BUILD-ALERTS.md BUILD-IMPOSS-TRAVEL.md BUILD-NOTES-LLM.md alerts.py main.py notes.py"

for f in $FILES; do
  echo "Downloading $f"
  curl -fsSL "$GIST/$f" -o "$f"

  # Unpack any zip archives, then remove the archive.
  if [[ "$f" == *.zip ]]; then
    unzip -o -q "$f" && rm "$f"
  fi
done

echo "Done. Files saved to $(pwd)"

#!/bin/bash
# Moves the "Retention: MinIO Cleanup" block above the "Processing: NAS -> MinIO" block.
# Usage: bash reorder.sh path/to/minio_push.sh   (writes <file>.new, original untouched)
set -euo pipefail
SRC=${1:?usage: bash reorder.sh path/to/minio_push.sh}
OUT="$SRC.new"

P=$(awk '/^[[:space:]]*# =+ Processing: NAS/{print NR; exit}' "$SRC")
R=$(awk '/^[[:space:]]*# =+ Retention: MinIO Cleanup/{print NR; exit}' "$SRC")
[[ -n $P && -n $R ]] || { echo "Section headers not found" >&2; exit 1; }
(( P < R )) || { echo "Cleanup is already above the push block" >&2; exit 1; }
# closing "done" of the cleanup loop: same indentation as its header
E_LINE=$(awk -v r="$R" 'NR==r{match($0,/^[[:space:]]*/); ind=substr($0,1,RLENGTH)}
  NR>r && index($0,ind "done")==1 && substr($0,length(ind)+5) ~ /^[[:space:]]*$/ {print NR; exit}' "$SRC")
[[ -n $E_LINE ]] || { echo "End of cleanup loop not found" >&2; exit 1; }

cp -p "$SRC" "$OUT"
{
  awk -v p="$P" 'NR<p' "$SRC"
  awk -v r="$R" -v e="$E_LINE" 'NR>=r && NR<=e' "$SRC"
  echo
  awk -v p="$P" -v r="$R" 'NR>=p && NR<r' "$SRC"
  awk -v e="$E_LINE" 'NR>e' "$SRC"
} > "$OUT"

bash -n "$OUT"
echo "Written: $OUT (moved lines $R-$E_LINE above line $P)"

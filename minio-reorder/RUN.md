# Cleanup first, then push

Replace every `<...>` with your own value. Run on a non-prod server.

## Step 1: Files in one test folder

Put `reorder.sh`, `minio_push.sh` and `minio_tp_thresholds.conf` (both from your feature branch) in your test folder.

## Step 2: Reorder

```bash
cd <your test folder>
dos2unix minio_push.sh minio_tp_thresholds.conf reorder.sh
cp -p minio_push.sh minio_push.sh.orig
bash reorder.sh minio_push.sh
```

Expected: `Written: minio_push.sh.new (moved lines ...)`. If it shows an error, stop.

## Step 3: Check and apply

```bash
diff -u minio_push.sh.orig minio_push.sh.new
diff <(sort minio_push.sh.orig) <(sort minio_push.sh.new)    # only one added blank line
cp minio_push.sh.new minio_push.sh
bash -n minio_push.sh && echo "Syntax OK"
```

## Step 4: Test (one paste, nothing to edit)

Run it inside your test folder, after Step 3. It uses a fake NAS and a fake MinIO in `./t`.
No real MinIO is touched and no mail is sent.

```bash
cat > run_test.sh <<'EOF'
D=$(pwd); T=$D/t
rm -rf "$T"; mkdir -p "$T/nas/reorder_test" "$T/minio/prd/data/inbound/reorder_test"
cat > "$T/mc" <<'MC'
#!/bin/bash
case $1 in
  cp)   mkdir -p "$(dirname "$3")" && cp "$2" "$3" ;;
  find) find "$2" -type f ;;
  rm)   rm -f "$2" ;;
  *)    echo "fake mc: unsupported $1" >&2; exit 1 ;;
esac
MC
chmod +x "$T/mc"
echo test > "$T/minio/prd/data/inbound/reorder_test/old_20250115.txt"
echo test > "$T/nas/reorder_test/new_20261201.txt"

sed -e "s#^[[:space:]]*NAS_BASE=.*#NAS_BASE=\"$T/nas\"#" \
    -e "s#^[[:space:]]*MINIO_BASE=.*#MINIO_BASE=\"$T/minio\"#" \
    -e "s#^[[:space:]]*MC_CMD=.*#MC_CMD=\"$T/mc\"#" \
    -e "s#^[[:space:]]*LOG_FILE=.*#LOG_FILE=\"$T/test.log\"#" \
    -e "s#/usr/sbin/sendmail#true#g" minio_push.sh > minio_push_test.sh

for v in NAS_BASE MINIO_BASE MC_CMD; do
  grep -q "^$v=\"$T/" minio_push_test.sh || { echo "STOP: $v not replaced"; exit 1; }
done
if grep -nE '^[^#]*(=.*(/prd/|_prod)|sendmail)' minio_push_test.sh; then
  echo "STOP: production value or mail left in the lines above"; exit 1
fi

bash minio_push_test.sh > "$T/run.log" 2>&1
grep -nE 'Starting minio (cleanup|processing)' "$T/run.log"
[ ! -e "$T/minio/prd/data/inbound/reorder_test/old_20250115.txt" ] && echo "PASS old file deleted" || echo "FAIL old file still there"
[ ! -e "$T/nas/reorder_test/new_20261201.txt" ] && echo "PASS new file left NAS" || echo "FAIL new file still in NAS"
find "$T/minio" -name 'new_20261201.txt' | grep -q . && echo "PASS new file uploaded" || echo "FAIL new file not uploaded"
EOF
bash run_test.sh
```

Pass: "cleanup" is listed before "processing", and there are three PASS lines.

## Step 4b: If it stopped on `LOG_DIR`

Paste both lines in the same folder:

```bash
sed -i '/^for v in /i mkdir -p "$T/logs"; sed -i "s#^[[:space:]]*LOG_DIR=.*#LOG_DIR=\\"$T/logs\\"#" minio_push_test.sh' run_test.sh
bash run_test.sh
```

## Step 5: Upload and raise the PR

1. In WinSCP, download `minio_push.sh` (NOT `minio_push_test.sh`) from your test folder.
2. In the web UI, open your feature branch and the folder that holds `minio_push.sh`.
3. Folder menu, Upload file(s), choose it, and commit to the same branch.
   Commit message: `#<story id>: run MinIO retention cleanup before NAS to MinIO push`
4. Open the commit diff. Only the cleanup block should move, plus one blank line.
   If every line shows as changed, stop (line endings differ).
5. Create a pull request into the main branch you branched from. Add your reviewer.

PR description:

> Moved the MinIO retention cleanup block above the NAS to MinIO push. No logic change.
> Tested on dev with a local fake NAS and fake mc: cleanup ran first, the old object was deleted
> and the new file was uploaded. Not tested against real MinIO or quota.

## Step 6: Final check on the PR

Commit diff verified: 1 file, -37 +38, cleanup block moved above the push block.

- PR target is the main branch you branched from.
- PR Files tab shows 1 changed file only. If it shows more, do not create it.
- Add your reviewer.

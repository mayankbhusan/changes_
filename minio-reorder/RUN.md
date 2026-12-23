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

## Step 3b: Find the non-prod values (read-only)

```bash
grep -nE 'prd|prod|LOG_FILE=|MAILTO=|CC=' minio_push.sh
find <your FDP dev folder> -maxdepth 3 -name mc -type f 2>/dev/null
```

Then, with the `mc` path printed above (keys are filtered out of the output):

```bash
<mc path> alias list | grep -viE 'key|token'
```

If there is no non-prod MinIO alias, stop. Do not test against production.

## Step 4: Make a non-prod test copy

The script in the test folder still has production values. Do not run `minio_push.sh` directly.

```bash
T_NAS='<non-prod inbound folder>'
T_MINIO='<non-prod MinIO path>'
T_MC='<non-prod mc path>'

sed -e "s#^NAS_BASE=.*#NAS_BASE=\"$T_NAS\"#" \
    -e "s#^MINIO_BASE=.*#MINIO_BASE=\"$T_MINIO\"#" \
    -e "s#^MC_CMD=.*#MC_CMD=\"$T_MC\"#" minio_push.sh > minio_push_test.sh
grep -nE '^(NAS_BASE|MINIO_BASE|MC_CMD)=' minio_push_test.sh
grep -nE 'prd|prod' minio_push_test.sh      # check for any other prod setting
grep -n 'MC_CMD find' minio_push_test.sh    # shows the folder cleanup scans
```

## Step 5: Create test files

`<cleanup sub-folder>` is the part after `$MINIO_BASE/` in the last line above.

```bash
echo test > /tmp/old_20250115.txt
"$T_MC" cp /tmp/old_20250115.txt "$T_MINIO/<cleanup sub-folder>/reorder_test/"
mkdir -p "$T_NAS/reorder_test" && echo test > "$T_NAS/reorder_test/new_20261201.txt"
```

## Step 6: Run the test copy

It refuses to start if a prod or unfilled value is left.

```bash
if grep -qE '^(NAS_BASE|MINIO_BASE|MC_CMD)=.*(prd|prod|<)' minio_push_test.sh; then
  echo "STOP: prod or unfilled value"
else
  bash minio_push_test.sh 2>&1 | tee /tmp/reorder_test.log
fi
grep -nE 'Starting minio|old_20250115|new_20261201' /tmp/reorder_test.log
```

Pass: cleanup starts before processing, the old file is deleted and the new one is uploaded.

## Step 7: Upload and raise the PR

Upload `minio_push.sh` (not the test copy) to your feature branch in the web UI.
Check that only one block moved, then raise the PR.

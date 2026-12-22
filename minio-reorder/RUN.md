# Reorder minio_push.sh: cleanup first, then push

## Run

Run from the work repo root, with reorder.sh copied there.

```bash
F=ansible/project_files/minio/minio_push.sh
bash reorder.sh "$F"          # writes $F.new, original untouched
diff -u "$F" "$F.new"         # one block moved, plus one blank line
bash -n "$F.new"              # syntax check
cp "$F.new" "$F" && rm "$F.new"
git diff --stat
```

Test in non-prod first: the cleanup step deletes objects.
Check the log shows "Starting minio cleanup" before "Starting minio processing".

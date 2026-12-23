# Fix the DEV sync-test DAGs

## Step 0: go to the `dags` folder

You are in `airflow_home`, so run:

```bash
cd dags
pwd          # must end with /airflow_home/dags
```

## Step 1: KEDW - find the bad row ("Expected N fields, saw M")

This sets `FILE` from the path inside the DAG, then lists every bad row. Paste the whole block:

```bash
export FILE="$(realpath ../../../..)$(grep -hE '^ *parent_metadata *=' *SYNC_TEST_KEDW.py | head -1 | grep -oE '"/[^"]+\.csv"' | tr -d '"')"
ls -l "$FILE"
python3 - <<'PY'
import csv, os
with open(os.environ['FILE'], newline='', errors='replace') as f:
    head = f.readline()
    d = max([',', '|', '\t', ';', '~'], key=head.count)
    n = len(next(csv.reader([head], delimiter=d)))
    print('delimiter', repr(d), 'columns', n)
    r = csv.reader(f, delimiter=d)
    for row in r:
        if len(row) > n:
            print('line', r.line_num + 1, 'fields', len(row), d.join(row)[:300])
PY
```

## Step 2: KEDW - fix a COPY and point the test DAG at it

The original belongs to another account, so leave it unchanged. Run after Step 1 (it uses `$FILE`).

Make the fixed copy:

```bash
export OUT="$(realpath "$(ls -d ../*sync_kedw)")/parent_metadata_fixed.csv"
python3 - <<'PY'
import os, re
with open(os.environ['FILE'], encoding='latin-1', newline='') as f:
    lines = f.read().split('\n')
out = []
for no, line in enumerate(lines, 1):
    if line.count('|') > 37:
        eol = '\r\n' if line.endswith('\r') else '\n'
        line, k = re.subn(r'daily(?=\d+(_[A-Z]+)?\|)', 'daily' + eol, line)
        print('line', no, 'splits made', k)
    out.append(line)
with open(os.environ['OUT'], 'w', encoding='latin-1', newline='') as f:
    f.write('\n'.join(out))
bad = [n for n, l in enumerate('\n'.join(out).split('\n'), 1) if l.count('|') > 37]
print('bad lines left:', bad)
PY
chmod 640 "$OUT"
```

It must end with `bad lines left: []`.

### Step 2b: point the KEDW test DAG at the copy (edit in your editor)

The `dags` folder is read-only for the shell login, so do not use `sed`. Open the KEDW test DAG in Notepad++, make these two edits, and upload it the usual way.

Line ~149 (`csv_file_path = ...`, no indent):

```python
csv_file_path = next(__import__('glob').iglob(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), '*sync_kedw', 'parent_metadata_fixed.csv')))
```

Line ~534 (`parent_metadata = ...`, keep the 4-space indent):

```python
    parent_metadata = csv_file_path
```

Check the server copy, then refresh Airflow:

```bash
grep -nE "^ *(parent_metadata|csv_file_path) *=" *SYNC_TEST_KEDW.py
```

Tell the owner of the original file about the two broken lines.

## Step 3: USLRR - point the config file to DEV (edit in your editor)

In the USLRR test DAG, replace these three lines, then upload:

```python
env = 'dev'
BASE_DAG_ID = 'fdp_products_dag_USLRR_synctest_' + env
_dag_config_path = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'airflow_dag_config.json')
```

## Step 4: USLRR - point the daily configs to your sync folder

In the same file, replace the `DAILY_DEP_CFG_GLOB = ...` line:

```python
DAILY_DEP_CFG_GLOB = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), '*sync_daily', 'product', '*_dependency_config.json')
```

Check the server copy:

```bash
grep -nE "^(env|BASE_DAG_ID|DAILY_DEP|USLRR_DEP|_dag_config_path)" *SYNC_TEST_USLRR.py
```

Keep the test DAGs paused.

## If KEDW then shows KeyError (missing table)

Above `def create_ing_tasks` add `_missing = set()`. Replace the `table_id = ...[ing_tab.strip()]` line with:

```python
table_id = ingestion_table_name_to_id_dict.get(ing_tab.strip())
if table_id is None:
    _missing.add(ing_tab.strip())
    continue
```

After the `create_ing_tasks()` call add:

```python
if _missing:
    raise RuntimeError("Missing tables: " + ", ".join(sorted(_missing)))
```

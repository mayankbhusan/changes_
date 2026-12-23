# DEV test of the UAT sync: change paths only, no logic changes

`<AF>` = the full path of your DEV Airflow home (the folder that contains `dags`).

| What | Comes from |
|---|---|
| Dependency configs (daily, USLRR, KEDW) | your PR branch, in the sync folders |
| Ingestion config and `parent_metadata.csv` | UAT |

## Step 1: find the UAT ingestion files

```bash
ls -ld /CTRLFW/FDP/uat*
find /CTRLFW/FDP/uat* \( -name '*ingestion_config.csv' -o -name 'parent_metadata.csv' \) 2>/dev/null
```

- Files listed: use those full paths in the DAG.
- Nothing listed: copy those files from the UAT server into `<AF>/dag_config_uat_sync_kedw/ingestion/` (replace the PR or DEV copies there) and point to that folder.

## Step 2: check the path lines in each test DAG

```bash
cd <AF>/dags
grep -nE "^ *(env|BASE_DAG_ID|NEW_DAG_ID|[A-Z_]*GLOB|_dag_config_path|csv_file_path|parent_metadata) *=|ingestion_config|/prd/" *SYNC_TEST*.py
```

## Step 3: correct only those lines (in Notepad++, then upload)

- `env = 'dev'`, and each test DAG has its own DAG ID.
- Dependency config paths point to the sync folders; ingestion config paths point to the UAT files from Step 1.
- `_dag_config_path` points to `<AF>/airflow_dag_config.json`.
- No `/prd/` paths are left.

KEDW lines ~149 and ~535, as plain paths:

```python
csv_file_path = '<full path of the UAT parent_metadata.csv>'
```

```python
    parent_metadata = csv_file_path
```

## Step 4: list KEDW tables missing from the UAT ingestion config

Read-only; no DAG change. Run from `<AF>`. Set `ING` to the folder holding the UAT ingestion config:

```bash
export ING=/folder/with/uat/ingestion_config
python3 - <<'PY'
import glob, json, os, re
base = 'dag_config_uat_sync_kedw'
have = set()
for p in glob.glob(os.environ['ING'] + '/*ingestion_config.csv'):
    with open(p, encoding='latin-1') as f:
        for line in f:
            have.update(c.strip().strip('"') for c in re.split(r'[|,;\t]', line))
def strings(x):
    if isinstance(x, dict):
        for k, v in x.items():
            yield k
            yield from strings(v)
    elif isinstance(x, list):
        for v in x:
            yield from strings(v)
    elif isinstance(x, str):
        yield x
missing = set()
files = glob.glob(base + '/product/*_dependency_config.json')
for p in files:
    with open(p, encoding='latin-1') as f:
        for s in strings(json.load(f)):
            for t in s.split(','):
                t = t.strip()
                if re.fullmatch(r'KEDW[A-Z]*_[A-Z0-9_]+', t) and t not in have:
                    missing.add(t)
if not have:
    raise SystemExit('No ingestion config found in ' + os.environ['ING'])
print('dependency files read:', len(files), '| ingestion values:', len(have))
print('missing:', len(missing))
print('\n'.join(sorted(missing)))
PY
```

Before sending the list to the sourcing team, check each name against your rename files (2a, 2b). A renamed table is a naming fix, not a missing table.

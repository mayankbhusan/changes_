# DEV test of the UAT sync: change paths only, no logic changes

`<AF>` = the full path of your DEV Airflow home (the folder that contains `dags`).

## Step 0: can this DEV server see UAT paths?

```bash
ls -ld /CTRLFW/FDP/uat*
```

- "No such file or directory": DAGs here cannot point to UAT; use Step 1.
- Listed: you can point to it, but it shows UAT as deployed now, without your unmerged PR changes.

## Step 1: copy the UAT files to DEV

Take them from UAT (or your UAT sync branch), not from PRD1. Put them in the sync folders:

| Files | DEV folder |
|---|---|
| Daily `*_dependency_config.json` | `<AF>/dag_config_uat_sync_daily/product/` |
| USLRR `*_dependency_config.json` | `<AF>/dag_config_uat_sync_USLRR/product/` |
| KEDW `*_dependency_config.json` | `<AF>/dag_config_uat_sync_kedw/product/` |
| `*ingestion_config.csv` | `ingestion/` inside the same sync folder |
| `parent_metadata.csv` | `<AF>/dag_config_uat_sync_kedw/ingestion/` |

## Step 2: check the path lines in each test DAG

```bash
cd <AF>/dags
grep -nE "^ *(env|BASE_DAG_ID|NEW_DAG_ID|[A-Z_]*GLOB|_dag_config_path|csv_file_path|parent_metadata) *=|ingestion_config|/prd/" *SYNC_TEST*.py
```

## Step 3: correct only those lines (in Notepad++, then upload)

- `env = 'dev'`, and each test DAG has its own DAG ID.
- Dependency config and ingestion config paths point to the matching sync folder above.
- `_dag_config_path` points to `<AF>/airflow_dag_config.json`.
- No `/prd/` paths are left.

KEDW lines ~149 and ~535, as plain paths:

```python
csv_file_path = '<AF>/dag_config_uat_sync_kedw/ingestion/parent_metadata.csv'
```

```python
    parent_metadata = csv_file_path
```

## Step 4: list KEDW tables missing from the UAT ingestion config

Read-only; no DAG change. Run from `<AF>`:

```bash
python3 - <<'PY'
import csv, glob, json, re
base = 'dag_config_uat_sync_kedw'
have = set()
for p in glob.glob(base + '/ingestion/*ingestion_config.csv'):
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
print('dependency files read:', len(files), '| ingestion values:', len(have))
print('missing:', len(missing))
print('\n'.join(sorted(missing)))
PY
```

Before sending the list to the sourcing team, check each name against your rename files (2a, 2b). A renamed table is a naming fix, not a missing table.

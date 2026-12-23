# DEV test of the UAT sync: change paths only, no logic changes

`<FDP>` = the folder that holds `dev` and `uat`. `<UAT_AF>` = `<FDP>/uat/tools_v2/executables/airflow_home`.

Dependency configs stay on your PR copies in the DEV sync folders. Only ingestion paths point to UAT.

## Now: USLRR "Invalid dependency token" error

Do not copy the ingestion file to DEV. Run from the DEV `dags` folder:

```bash
grep -n "ingestion" *SYNC_TEST_USLRR.py | grep -nE "csv|GLOB|glob|/"
grep -c "EBBS_LN_EBBS_LN_ACCOUNTMISC" <FDP>/uat/tools_v2/executables/airflow_home/dag_config/ingestion/ebbs_ingestion_config.csv
```

- The first command shows the ingestion path the server copy reads. It must be exactly:

```python
'<FDP>/uat/tools_v2/executables/airflow_home/dag_config/ingestion/*ingestion_config.csv'
```

- If it is anything else, change only that path in Notepad++, upload, and run the first command again.
- The second command should print 1 or more (exact letter case).

## Step 1: UAT ingestion paths

| Test DAG | Ingestion config path |
|---|---|
| Daily (`DEV_SYNC_TEST`) | `<UAT_AF>/dag_config/ingestion/*ingestion_config.csv` |
| USLRR (uses the daily one) | `<UAT_AF>/dag_config/ingestion/*ingestion_config.csv` |
| KEDW | `<UAT_AF>/dag_config_kedw/ingestion/*ingestion_config.csv` |
| Monthly | `<UAT_AF>/dag_config_monthly/ingestion/*ingestion_config.csv` |

Check that UAT `parent_metadata.csv` is there too:

```bash
ls -l <FDP>/uat/metadata_upload/ingestion_metadata/parent_metadata.csv
```

## Step 2: find the path lines in each test DAG

From the DEV `dags` folder:

```bash
grep -nE "ingestion_config|parent_metadata\.csv|csv_file_path *=|parent_metadata *=|_GLOB *=|_dag_config_path *=|^env|/prd/" *SYNC_TEST*.py
```

## Step 3: change only those lines (Notepad++, then upload)

- Every ingestion config glob: the path from the Step 1 table.
- USLRR and daily dependency globs: keep your DEV sync folders.
- `env = 'dev'`, a separate DAG ID per test DAG, `_dag_config_path` on the DEV file, no `/prd/` paths.
- KEDW lines ~149 and ~535 (only if the `ls` in Step 1 found the file):

```python
csv_file_path = '<FDP>/uat/metadata_upload/ingestion_metadata/parent_metadata.csv'
```

```python
    parent_metadata = csv_file_path
```

Then refresh Airflow and keep the test DAGs paused.

## Step 4: list KEDW tables missing from the UAT ingestion config

Read-only; no DAG change. Run from the DEV `airflow_home` folder. Replace `<FDP>` first. `ING` is the UAT KEDW ingestion folder:

```bash
export ING=<FDP>/uat/tools_v2/executables/airflow_home/dag_config_kedw/ingestion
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

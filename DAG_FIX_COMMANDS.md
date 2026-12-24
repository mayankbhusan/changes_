# DEV test of the UAT sync: change paths only, no logic changes

`<FDP>` = the folder that holds `dev` and `uat`. `<UAT_AF>` = `<FDP>/uat/tools_v2/executables/airflow_home`.

Dependency configs stay on your PR copies in the DEV sync folders. Only ingestion paths point to UAT.

## Now: daily DAG parent_metadata, point to UAT (lines 375 and 1874)

### Step 1: change the two lines in `fdp_products_dag_DEV_SYNC_TEST.py` (path only)

Line 375:

```
csv_file_path = '/CTRLFW/FDP/uat/metadata_upload/ingestion_metadata/parent_metadata.csv'
```

Line 1874 (keep the spaces at the start of the line):

```
parent_metadata = csv_file_path
```

Save, upload, wait 2 minutes, refresh.

### Step 2: only if line 1537 still fails (read-only)

Lists only the missing table_ids that the daily product configs actually use.

```
clear; cd /CTRL*/FDP && cat dev/tools_v2/executables/airflow_home/dag_config_uat_sync_daily/product/*.json | tr '",' '\n\n' | tr -d ' \r' | sort -u | awk -F'|' 'FILENAME=="-"{t[$0]=1;next} {gsub(/\r| /,"")} FILENAME~/parent_metadata/{ids[$1]=1;next} FNR>1 && NF>1 && !($2 in ids) && (($1 in t)||($5 in t)){print $2" | "$1}' - uat/metadata_upload/ingestion_metadata/parent_metadata.csv uat/tools_v2/executables/airflow_home/dag_config/ingestion/*ingestion_config.csv
```

## Now: daily DAG, which parent_metadata it reads (read-only)

```
clear; cd /CTRL*/FDP/dev/tools_v2/executables/airflow_home/dags && f=fdp_products_dag_DEV_SYNC_TEST.py; grep -n "parent_metadata" $f; echo "--- code at 1515-1537 ---"; sed -n '1515,1537p' $f
```

Send a photo. Do not send the long missing table_id list to sourcing yet.

## Now: daily DAG IndexError line 1537 (read-only check)

```
cd /CTRL*/FDP && grep -n "parent_metadata" dev/tools_v2/executables/airflow_home/dags/fdp_products_dag_DEV_SYNC_TEST.py; echo "--- table_id missing in UAT parent_metadata ---"; awk -F'|' '{gsub(/\r| /,"")} NR==FNR{ids[$1]=1;next} FNR>1 && NF>1 && !($2 in ids){print FILENAME" line "FNR": "$1" | "$2}' uat/metadata_upload/ingestion_metadata/parent_metadata.csv uat/tools_v2/executables/airflow_home/dag_config/ingestion/*ingestion_config.csv
```

Send a photo of the whole output. Do not edit anything yet.

## Now: 24 Dec, SPLICE 5326 and CM_CLIENT_FIN (as agreed with Zilesh)

### Step 1: confirm the UAT SPLICE row is saved on the server (read-only)

```
sed -n '16p' /CTRLFW/FDP/uat/tools_v2/executables/airflow_home/dag_config_monthly/ingestion/splice_ingestion_config.csv
```

Expected: `SPLICE_ALL_SPLICE_WATERFALL|5326|2200||SPLICE_WATERFALL|Y|21,22,23,24,25,26,27,28,29,30,31`

**ON HOLD: do not run Step 2 until Step 1 shows `5326`.** UAT still has the old value and cannot be uploaded to directly. Step 3 can be run now.

### Message for Zilesh

> UAT still has the old value in `dag_config_monthly/ingestion/splice_ingestion_config.csv` line 16 (checked on the server today). I can't upload to UAT directly. Who can deploy the change to `5326`, or should I raise it through a PR/deployment? Until then the monthly test DAG uses a corrected copy on DEV.

### Step 2: monthly DAG, line 173 of `fdp_products_dag_me_DEV_SYNC_TEST.py`, back to UAT

```
'/CTRLFW/FDP/uat/tools_v2/executables/airflow_home/dag_config_monthly/ingestion/*ingestion_config.csv'
```

Keep the `):` at the end of the line, save and upload.

### Step 3: rename CMT_CLIENT_FIN to CM_CLIENT_FIN in the DEV dependency config copies

No ingestion config change: UAT ingestion already has `CM_CLIENT_FIN`.

```
cd /CTRLFW/FDP/dev/tools_v2/executables/airflow_home && grep -rnw CMT_CLIENT_FIN dag_config_uat_sync_daily dag_config_uat_sync_USLRR; grep -rlw CMT_CLIENT_FIN dag_config_uat_sync_daily dag_config_uat_sync_USLRR | xargs -r sed -i 's/\bCMT_CLIENT_FIN\b/CM_CLIENT_FIN/g'; echo "--- after ---"; grep -rnw CM_CLIENT_FIN dag_config_uat_sync_daily dag_config_uat_sync_USLRR
```

Make the same rename in the PR branch files, or the next copy brings the old name back.

Daily DAG: no line to change, line 202 already reads the UAT ingestion config.

## Now: monthly temporary DEV test copy (SPLICE row)

Temporary, only to find further errors. UAT is not changed. The DAG code logic is not changed.

### Step 1: copy UAT monthly ingestion to DEV and correct line 16 in the copy

```
S=/CTRLFW/FDP/uat/tools_v2/executables/airflow_home/dag_config_monthly/ingestion; D=/CTRLFW/FDP/dev/tools_v2/executables/airflow_home/dag_config_uat_sync_monthly/ingestion_tmp_fix; mkdir -p $D && cp $S/*.csv $D/ && sed -i '16s/|5321,22,23,24,25,26,27,28,29,30,31|/|5326|/' $D/splice_ingestion_config.csv && sed -n '16p' $D/splice_ingestion_config.csv
```

Expected output:

```
SPLICE_ALL_SPLICE_WATERFALL|5326|2200||SPLICE_WATERFALL|Y|21,22,23,24,25,26,27,28,29,30,31
```

If it says `Permission denied`, stop and send a photo.

### Step 2: line 173 of `fdp_products_dag_me_DEV_SYNC_TEST.py` (only the path changes)

Replace the quoted path with:

```
'/CTRLFW/FDP/dev/tools_v2/executables/airflow_home/dag_config_uat_sync_monthly/ingestion_tmp_fix/*ingestion_config.csv'
```

Keep the `):` at the end of the line. Upload with WinSCP, wait 2 minutes, refresh Airflow. Keep the DAG paused.

### Step 3: after UAT is corrected

Put line 173 back to:

```
'/CTRLFW/FDP/uat/tools_v2/executables/airflow_home/dag_config_monthly/ingestion/*ingestion_config.csv'
```

## Now: monthly SPLICE row (read-only check, then message)

Lists every UAT monthly ingestion row with a comma in `table_id`, then looks up ID 5326 in UAT `parent_metadata.csv`:

```bash
cd /CTRL*/FDP/uat && awk -F'|' '$2 ~ /,/ {print FILENAME" line "FNR": "$1" | "$2}' tools_v2/executables/airflow_home/dag_config_monthly/ingestion/*.csv; grep -nE "(^|\|)5326(\||$)" metadata_upload/ingestion_metadata/parent_metadata.csv | cut -c1-200
```

Message for Zilesh:

> Monthly sync DAG on DEV is failing on a UAT data error. In `dag_config_monthly/ingestion/splice_ingestion_config.csv` line 16 (`SPLICE_ALL_SPLICE_WATERFALL`), `table_id` is `5321,22,23,24,25,26,27,28,29,30,31`. The PRD1 copy on DEV has `5326`, and UAT `parent_metadata.csv` (line 7697) lists `5326` as `SPLICE_ALL_WATERFALL`. No other UAT monthly ingestion row has a comma in `table_id`. Can we correct UAT to `5326`?

## Now: monthly DAG invalid task id (read-only check)

```bash
cd /CTRL*/FDP && grep -n "SPLICE_ALL_SPLICE_WATERFALL" uat/tools_v2/executables/airflow_home/dag_config_monthly/ingestion/*.csv prd1/tools/executables/airflow_home/dag_config_monthly/ingestion/*.csv
```

## Now: monthly DAG, what is left

1. Line 173 (keep indentation):

```python
'/CTRLFW/FDP/uat/tools_v2/executables/airflow_home/dag_config_monthly/ingestion/*ingestion_config.csv'):
```

2. Line 763 (keep indentation):

```python
parent_metadata = csv_file_path
```

3. `airflow_home/dag_config_uat_sync_monthly/product/` is empty: upload all the `*_dependency_config.json` files from `dag_config_monthly/product` on your PR branch.
4. Upload the DAG, then run the check command in "create the monthly test DAG", step 6.

## Now: create the monthly test DAG

1. In ADO, on the same branch you used for the daily test DAG, download `ansible/project_files/dags/fdp_products_dag_me.py`.
2. Rename it to `fdp_products_dag_me_DEV_SYNC_TEST.py`.
3. Confirm it is the monthly DAG (search the file for `dag_config_monthly`). If it is not there, stop.
4. Change only these:

| Item | Set to |
|---|---|
| `env` | `'dev'` |
| DAG id | `fdp_products_dag_me_DEV_SYNC_TEST_` + env |
| product config path | DEV `airflow_home/dag_config_uat_sync_monthly/product/` |
| ingestion config path | UAT `airflow_home/dag_config_monthly/ingestion/` |
| `parent_metadata.csv` path (every occurrence) | `/CTRLFW/FDP/uat/metadata_upload/ingestion_metadata/parent_metadata.csv` |

Keep each file-name pattern at the end of the paths as it is.

Line 173 (confirmed monthly; note `tools` becomes `tools_v2`), keep the indentation:

```python
'/CTRLFW/FDP/uat/tools_v2/executables/airflow_home/dag_config_monthly/ingestion/*ingestion_config.csv'):
```

5. Upload to the DEV `dags` folder. Do not upload a `schedule_` file, and keep the DAG paused.
6. Run this and photograph the output:

```bash
cd /CTRL*/FDP/dev/tools_v2/executables/airflow_home/dags && grep -nE "^env|DAG_ID|dag_id *=|dag_config|parent_metadata" fdp_products_dag_me_DEV_SYNC_TEST.py; ls ../dag_config_uat_sync_monthly/product
```

## Now: KEDW ParserError (path changes only)

In `fdp_products_dag_dev_SYNC_TEST_KEDW.py`:

Line 149:

```python
csv_file_path = '/CTRLFW/FDP/uat/metadata_upload/ingestion_metadata/parent_metadata.csv'
```

Line 535 (keep its indentation):

```python
parent_metadata = csv_file_path
```

Line 56: the folder must be `dag_config_kedw/ingestion`, not `dag_config_uat_sync_kedw/ingestion`.

Save, upload, then confirm the server file has the changes:

```bash
cd /CTRL*/FDP/dev/tools_v2/executables/airflow_home/dags && grep -nE "parent_metadata|ingestion_config.csv" fdp_products_dag_dev_SYNC_TEST_KEDW.py
```

## Message for Zilesh

> Daily sync DAG on DEV has two dependency issues:
>
> 1. PR config has `CMT_CLIENT_FIN` (PRD1 spelling), but UAT uses `CM_CLIENT_FIN` (table ID 6182). OK to use the UAT name?
> 2. `VALENVION_DELTA_TEMP` (in `trd_valutn` config) is not defined in UAT, and I found no definition in the PRD1 copy on DEV. Should sourcing add it, or should we remove the dependency?

## Now: which CMT name does UAT's product config use? (read-only, from the UAT ingestion folder)

```bash
grep -noE "CMT?_CLIENT_FIN" ../product/prty_intg_dependency_config.json
```

## Now: compare the CMT row in UAT (read-only)

```bash
cd /CTRL*/FDP/uat/tools_v2/executables/airflow_home/dag_config/ingestion && head -1 cmt_ingestion_config.csv && grep -n "CMT_ALL_CM_CLIENT_FIN" cmt_ingestion_config.csv
```

## Now: check the two names in PRD1 (read-only, run on the PRD1 server)

```bash
cd /CTRL*/FDP/prd1/tools/executables/airflow_home && grep -rnE "CMT_CLIENT_FIN|VALENVION_DELTA_TEMP" dag_config*/ | cut -c1-220
```

## Now: daily DAG invalid tokens (read-only check)

Run both from the `dags` folder, then photograph the whole output.

```bash
grep -n "airflow_home/dag_config" fdp_products_dag_DEV_SYNC_TEST.py
grep -rnE "CMT_CLIENT_FIN|VALENVION_DELTA_TEMP" ../../../../../uat/tools_v2/executables/airflow_home/dag_config ../dag_config_uat_sync_daily | cut -c1-220
```

## Now: USLRR IndexError at line 1581 (path change only)

Cause: `source`, `tp`, `country`, `ack_type` are added to each row only if the table id is found in `parent_metadata.csv` (line 369). A table missing from that file keeps only 3 values.

In `fdp_products_dag_DEV_SYNC_TEST_USLRR.py`, on **line 369** and **line 1926**, replace `' + env + '` with `uat` (keep the quotes around the whole path as one string). Save, upload, refresh Airflow.

- Same IndexError again: that table is missing from UAT `parent_metadata.csv`.
- FileNotFoundError or PermissionError: the UAT file is not there or Airflow cannot read it.

## Now: USLRR line 213 reads ingestion config from prd1

In Notepad++, on line 213 of the USLRR test DAG, change only the path. Keep the indent and the `):` at the end.

- `prd1` becomes `uat`
- `tools` becomes `tools_v2`

Upload, then check from the DEV `dags` folder (expect one line, containing `uat/tools_v2`):

```bash
grep -n "ingestion_config.csv" *SYNC_TEST_USLRR.py
```

Run the same check for the other two test DAGs:

```bash
grep -n "ingestion_config.csv" *SYNC_TEST.py *SYNC_TEST_KEDW.py
```

## Now: KEDW line 56 has the wrong UAT folder

On line 56 of the KEDW test DAG, change only the folder name. Keep the indent and the `):` at the end.

- `dag_config_uat_sync_kedw` becomes `dag_config_kedw`

Leave line 38 as it is (dependency configs stay on the DEV sync folder).

Upload, then check from the DEV `dags` folder:

```bash
grep -nE "ingestion_config.csv|_dependency_config.json" *SYNC_TEST_KEDW.py
```

Expect `uat/.../dag_config_kedw/ingestion` for ingestion and `dev/.../dag_config_uat_sync_kedw/product` for dependencies.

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

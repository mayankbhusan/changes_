# DEV sync-test DAG fixes

Set these once per shell:

```bash
export AF_HOME=/path/to/dev/airflow_home     # your dev Airflow home
cd "$AF_HOME/dags"
export USLRR_DAG=your_uslrr_dag.py
export KEDW_DAG=your_kedw_dag.py
```

## 1. USLRR: "Missing DAG config file" (points to prd)

Replace the `_dag_config_path = ...` line:

```python
_dag_config_path = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'airflow_dag_config.json')
```

Replace the `DAILY_DEP_CFG_GLOB = ...` line (put your daily sync folder name in place of DAILY_SYNC_FOLDER):

```python
DAILY_DEP_CFG_GLOB = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'DAILY_SYNC_FOLDER', 'product', '*_dependency_config.json')
```

Upload, then check the server copy:

```bash
grep -nE "^(env|BASE_DAG_ID|DAILY_DEP|USLRR_DEP|_dag_config_path)" "$USLRR_DAG"
```

Keep the DAG paused until you confirm its DAG ID is unused and no task points at prd.

## 2. KEDW: pandas ParserError (bad row in a data file)

Find the file and delimiter:

```bash
grep -nE "read_csv|read_table|\.csv" "$KEDW_DAG"
```

Inspect the header and the bad row (change 1648 if the error names another line):

```bash
export FILE=/path/from/previous/command.csv
sed -n '1p;1647,1649p' "$FILE" | cat -A
```

Back up before editing:

```bash
cp "$FILE" "$FILE.bak_$(date +%Y%m%d_%H%M)"
```

- Two records on one line: restore the line break.
- Delimiter inside a value: wrap the value in double quotes.
- Row in another format: rewrite it to match the header.
- Do not use `on_bad_lines='skip'`; it silently drops tables.

## 3. KEDW: list all missing tables at once (temporary)

Above `def create_ing_tasks`:

```python
_missing = set()
```

Replace the `table_id = ingestion_table_name_to_id_dict[...]` line, same indentation:

```python
table_id = ingestion_table_name_to_id_dict.get(ing_tab.strip())
if table_id is None:
    _missing.add(ing_tab.strip())
    continue
```

Directly after the `create_ing_tasks()` call:

```python
if _missing:
    raise RuntimeError("Missing tables: " + ", ".join(sorted(_missing)))
```

Remove these lines once the names are fixed.

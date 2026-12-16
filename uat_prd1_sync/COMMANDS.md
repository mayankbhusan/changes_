# UAT vs PRD1 DAG config sync - commands

Run everything from your working folder (`test_mayank`). No hostnames, IPs or passwords
are stored in this file. Never re-run `classify_extra.py` or `changed_summary.py`
(they overwrite their own outputs).

Folders used: `airflow_home_uat`, `airflow_home_prd1`, `repo_dags` (repo copy),
`out_services` (128 added services), `repo_plus` (= repo_dags + out_services).

Rule agreed with Zilesh:
- Whatever is in PRD1 must be in UAT. UAT extras are ignored.
- DAILY and USLRR must not overlap. KEDW and MONTHLY must not overlap.
- Exceptions need his decision: renames, known PRD1 mistakes, partition value differences.

---

## 1. Build the current "final" state of the PR (new folder, must not exist yet)

```
cp -r repo_plus repo_final
cp -r out_monthly/. repo_final/
cp -r out_daily_rm/. repo_final/
cp repo_dags/dag_config/product/trd_dependency_config.json repo_final/dag_config/product/
```
If you remove more services later, also copy that output folder:
`cp -r <out_folder>/. repo_final/`

## 2. Check every added service against every other folder (read-only)

```
python3 check_overlaps.py repo_final airflow_home_prd1 added_services_report.csv
```
Expected: `checked (still in PR): {'DAILY': 100, 'USLRR': 8, 'KEDW': 18}` and
`FOUND IN ANOTHER FOLDER: 0`. It writes `overlaps.csv`.

## 3. Remove an overlap (only after Zilesh agrees)

Example: services we added to DAILY that also sit in MONTHLY - remove the MONTHLY copy.

```
python3 make_removal_csv.py repo_final overlaps.csv DAILY MONTHLY dup_daily_vs_monthly.csv
python3 remove_services.py repo_final dup_daily_vs_monthly.csv out_daily_vs_monthly_rm
cp -r out_daily_vs_monthly_rm/. repo_final/
python3 check_overlaps.py repo_final airflow_home_prd1 added_services_report.csv
```
`own` / `other` can be DAILY, MONTHLY, USLRR or KEDW. The last command must say 0.

Wanted result of `remove_services.py`: only `OK` lines and `FILES NEEDING CHECK: 0`.
A `CHECK ... would leave product empty` means PRD1 must be copied instead (step 4).

## 4. Product that PRD1 keeps empty (`{PRODUCT: {}}`)

```
python3 - <<'EOF'
import json, shutil, os
os.makedirs('out_monthly/dag_config_monthly/product', exist_ok=True)
for f, prod in [('vol','VOL'),('prvsn','PRVSN'),('acct_cltrl_rltd','ACCT_CLTRL_RLTD')]:
    src = 'airflow_home_prd1/dag_config_monthly/product/%s_dependency_config.json' % f
    p = json.load(open(src))
    ok = (p == {prod: {}})
    print(f, p, 'COPIED' if ok else 'NOT COPIED')
    if ok:
        shutil.copyfile(src, 'out_monthly/dag_config_monthly/product/%s_dependency_config.json' % f)
EOF
ls out_monthly/dag_config_monthly/product | wc -l
```

## 5. Quick checks

```
ls <out_folder>/<dag_config_folder>/product                       # what will be uploaded
diff repo_dags/dag_config/product/<file> <out_folder>/dag_config/product/<file> | head -50
python3 -c "import json,sys; json.load(open(sys.argv[1])); print('valid json')" <file>
grep -c ' > ' by_folder/daily/prd1_only_services.txt              # services
grep -c '.json' by_folder/daily/prd1_only_services.txt            # files
```

## 6. Upload to the PR (ADO web UI, Git push is blocked)

1. Download the changed files from the server with WinSCP in **Binary** mode.
2. ADO -> Repos -> branch `feature/18097663_DAG_SYNC_BETWEEN_UAT_PRD1`.
3. Open `ansible/project_files/non_prod_dags/<dag_config folder>/product/` -> Upload file(s) -> Commit to the same branch.
4. Files tab of the PR: removals show red lines only; added services show green lines only.

## 7. Still pending

- 3 services in DAILY (`ACCT-TSYS-CACCOUNTS`, `ACCT-TSYS-CARDX`, `ACCT-TSYS-CINSTALMENTS`)
  also exist in UAT MONTHLY `acct`; PRD1 has them only in DAILY. Waiting for Zilesh: remove from MONTHLY?
- LN service added with `DTP_MY_*` dependencies (known PRD1 mistake): ask Zilesh keep or skip.
- Next PR: 167 pure-add table additions (`apply_pure_add.py`, base = `repo_final`, never plain `repo_dags`),
  218 real-extra rows, 23 partition rows, monthly `run_on_days` (`ecl_prvsn_rtl`: 26 in UAT vs 01 in PRD1).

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

## 7. Round 2 - decisions (21 Dec)

- Jaya Prakash (BA): TSYS product services are consumed month-end only but ingestion runs daily; list to be
  confirmed by BAs in January. Guna: proceed with the sync EXCEPT these 3 services:
  `ACCT-TSYS-CACCOUNTS`, `ACCT-TSYS-CARDX`, `ACCT-TSYS-CINSTALMENTS`.
  -> take them back OUT of DAILY (UAT stays as it was: they remain in MONTHLY). Revisit in January.
- Add the missing tables (`dependencies`) that PRD1 has: `pure_add.csv` (167) and `swap_real_extra.csv` (218).
  Known PRD1 mistakes are HELD (not added): `MASTCRG_EGLEX_NP`, `DTP_MY_*` in LN services -> ask Zilesh.
- NOT in this round (Zilesh decides first): partition_details differences (23), monthly `run_on_days`
  (`ecl_prvsn_rtl` 26 vs 01), the UAT GB/MY mistakes.

### 7a. Take the 3 TSYS services out of DAILY

`repo_final` = what the PR holds right now. All new work goes into a NEW folder `repo_r2` (must not exist).

```
cp -r repo_final repo_r2
python3 list_to_removal_csv.py repo_final DAILY tsys_rm.csv ACCT-TSYS-CACCOUNTS ACCT-TSYS-CARDX ACCT-TSYS-CINSTALMENTS
python3 remove_services.py repo_final tsys_rm.csv out_tsys_rm
cp -r out_tsys_rm/. repo_r2/
diff repo_dags/dag_config/product/acct_dependency_config.json repo_r2/dag_config/product/acct_dependency_config.json && echo SAME_AS_ORIGINAL_UAT
```
Expected: `3 of 3 rows written`, one `OK ... -3 services`, `FILES NEEDING CHECK: 0`.
`SAME_AS_ORIGINAL_UAT` means the PR no longer changes the daily `acct` file at all (good).

### 7b. Add the missing tables

```
python3 filter_rows.py swap_real_extra.csv swap_keep.csv swap_hold.csv
python3 apply_pure_add.py repo_r2 pure_add.csv out_dep1
cp -r out_dep1/. repo_r2/
python3 apply_pure_add.py repo_r2 swap_keep.csv out_dep2
cp -r out_dep2/. repo_r2/
```
- `NOT FOUND, skipped` lines are expected for services we removed on purpose (USLRR copies in DAILY, emptied monthly files).
- Every file line must end with `OK`. Any `CHECK (changed lines=...)` or `SKIPPED` -> stop and send a screenshot.
- `swap_hold.csv` = rows held back for Zilesh.

### 7c. Verify against PRD1 (read-only, new output file)

```
python3 dag_diff.py repo_r2 airflow_home_prd1 > check_r2.csv
python3 remaining_diff.py check_r2.csv
```
Expected: `dependencies: PRD1 has tables UAT lacks (still to add)` = only the HELD tables;
`PRD1_ONLY` = 5 (2 `trd` services kept out because they are in USLRR + the 3 TSYS services).

### 7c-2. Split the 'still to add' number into rename-only vs really missing (read-only)

```
python3 remaining_real.py check_r2.csv
```
RENAME-ONLY = PRD1 uses a different NAME for a table UAT already has (EBBS_DF_.. vs EBBS_.., RLS_, HOGAN_ ...): nothing is missing, Zilesh decides naming.
REAL = table exists only in PRD1 (should be just the held ones).

### 7d. Collect only the files that changed in this round (run from test_mayank, NOT inside repo_r2)

```
pwd
python3 collect_changed.py repo_r2 repo_final upload_r2
```
`pwd` must end with `/test_mayank`. The script never writes outside `upload_r2` and handles file names with spaces.
(Do NOT use the old `for f in $(find ...)` loop: it breaks on names with spaces and writes to `../upload_r2` if you are in the wrong folder.)
Download `upload_r2` with WinSCP (Binary) and upload each file to the same folder name under
`ansible/project_files/non_prod_dags/` on the PR branch (see section 6).

### 7e. Where we are (21 Dec) - run these next, in this order

Done already on the server: `repo_r2` created; 7b table additions applied (pass 1 +377 tables, pass 2 +477 tables, all OK;
3 rows held in `swap_hold.csv`). The first try of 7a failed (old CSV header) - redo it like this. It MUST run on `repo_r2`
(not `repo_final`), otherwise the table additions to the daily `acct` file are lost:

```
sed -i '1s/.*/kedw_file,product,service,also_in_monthly_file/' tsys_rm.csv
python3 remove_services.py repo_r2 tsys_rm.csv out_tsys_rm
cp -r out_tsys_rm/. repo_r2/
grep -cE 'ACCT-TSYS-(CACCOUNTS|CARDX|CINSTALMENTS)"' repo_r2/dag_config/product/acct_dependency_config.json
```
Expected: `OK ... -3 services`, `FILES NEEDING CHECK: 0`, grep prints `0`.
(The fixed `list_to_removal_csv.py` / `make_removal_csv.py` in this folder already write the right header.)

Then run 7c (verify) and 7d (collect files), and send the screenshots.

### 7f. Check the 54 files, then upload to the PR (21 Dec: collect_changed gave 54 files)

On the server, from `test_mayank`. Prints `BAD <file>` for any file that is not valid JSON, then the count. Expect NO "BAD" line and `checked: 54`:
```
find upload_r2 -name '*.json' | while read f; do python3 -c 'import json,sys; json.load(open(sys.argv[1]))' "$f" 2>/dev/null || echo "BAD $f"; done; echo "checked: $(find upload_r2 -name '*.json' | wc -l)"
```
Then:
1. WinSCP (Binary): download the whole `upload_r2` folder to your laptop.
2. ADO -> PR branch `feature/18097663_DAG_SYNC_BETWEEN_UAT_PRD1` -> Files -> open
   `ansible/project_files/non_prod_dags/<folder>/product/` -> `...` -> Upload file(s) -> select ALL files from the SAME folder name in `upload_r2` -> Commit.
3. Do it once per folder (4 times). Expected counts: `dag_config/product` 37, `dag_config_monthly/product` 11, `dag_config_USLRR/product` 4, `dag_config_kedw/product` 2.
4. Open the PR Files tab and check the changed-file count.


## 8. PR #18097663 shows "2 merge conflicts" (prty_intg, sub_ldgr) - 21 Dec

Cause: someone changed the same two files on `catalyst/main` after our branch was created.
Do NOT click "Take source" / "Take target" yet. First build a file that has THEIR change AND OURS.

### 8a. Download the CURRENT versions from the target branch (ADO, in the browser)
ADO -> Repos -> Files -> branch selector: `catalyst/main` -> open each path below -> `...` -> Download:
- `ansible/project_files/non_prod_dags/dag_config/product/prty_intg_dependency_config.json`
- `ansible/project_files/non_prod_dags/dag_config/product/sub_ldgr_dependency_config.json`
- `ansible/project_files/non_prod_dags/dag_config_USLRR/product/sub_ldgr_dependency_config.json`

The two `sub_ldgr` files have the same name: after the 2nd download remove the " (1)" from its name.
(The 3rd file is only to find out whether the USLRR one is also changed on main.)

### 8b. Put them on the server (WinSCP, Binary) in these folders - create them if missing
```
/CTRLFW/FDP/dev/ingestion/scripts/test_mayank/main_latest/dag_config/product/          <- prty_intg + sub_ldgr (daily)
/CTRLFW/FDP/dev/ingestion/scripts/test_mayank/main_latest/dag_config_USLRR/product/    <- sub_ldgr (USLRR)
```
Also copy `uat_prd1_sync/merge3.py` from GitHub into `test_mayank`.

### 8c. Merge + check (read-only on your folders; writes only into merged_r2)
```
pwd
ls main_latest/dag_config/product main_latest/dag_config_USLRR/product
python3 merge3.py repo_dags repo_r2 main_latest merged_r2 dag_config/product/prty_intg_dependency_config.json dag_config/product/sub_ldgr_dependency_config.json dag_config_USLRR/product/sub_ldgr_dependency_config.json
```
Read the result per file:
- `base->mine` must be about `-2 +2` for prty_intg and about `-55 +87` for daily sub_ldgr (= the PR diff). If it is very different, STOP and send the screenshot.
- `THEIRS UNCHANGED` = that file is not the conflict, nothing to do for it.
- `MERGED OK` = merged and verified file is in `merged_r2/...` (this one gets uploaded).
- `CONFLICTS n` = both changed the same lines; the tool lists them. Send the screenshot. Nothing is written for upload (only `.CONFLICT` file).
- `VERIFY FAILED` = send the screenshot. Never upload `.CONFLICT` or `.UNVERIFIED` files.

### 8d. 21 Dec result and the re-run (copy the NEW merge3.py from GitHub to the server first, overwrite the old one)
Result of 8c: base is right (`-2 +2` and `-55 +87`), USLRR `sub_ldgr` is NOT changed on main (nothing to do for it), and 2 small conflicts:
- `prty_intg` (daily): both sides only ADDED tables to the same dependencies line (target added `SCRCRD-CMT_BPSI-SCORECARD`, we added 5 tables).
- `sub_ldgr` (daily): both sides APPENDED new services at the end of the file (target added `SUB_LDGR-EBBS-FPSLPL_EGLEX_AE`).
Both are safe to combine. Re-run with `--auto` (only combines those two safe patterns; anything else stays a conflict):
```
python3 merge3.py repo_dags repo_r2 main_latest merged_r2 dag_config/product/prty_intg_dependency_config.json dag_config/product/sub_ldgr_dependency_config.json --auto
ls -l merged_r2/dag_config/product
```
Expected: `MERGED OK` for both and `ALL OK`; for sub_ldgr `merged` services = `mine` services + 1. `ls` must show the two files WITHOUT `.CONFLICT`/`.UNVERIFIED`.

### 8e. Merged OK (21 Dec: prty_intg ok; sub_ldgr merged 501 = mine 500 + 1 new service from main). Upload + resolve in ADO
1. WinSCP (Binary): download from `test_mayank/merged_r2/dag_config/product/` to your laptop: `prty_intg_dependency_config.json` and `sub_ldgr_dependency_config.json`.
2. ADO -> branch `feature/18097663_DAG_SYNC_BETWEEN_UAT_PRD1` -> Files -> `ansible/project_files/non_prod_dags/dag_config/product/` -> `...` -> Upload file(s) -> select BOTH files -> Commit (they replace the old ones).
3. PR #18097663 -> Overview -> click "2 merge conflicts" -> Resolve conflicts. For each of the 2 files choose the SOURCE version
   ("Take source version" = your branch, which now already contains main's change + ours) -> complete/resolve.
   If the options look different from this, STOP and send a screenshot.
4. Check on the Files tab: `prty_intg` contains `SCRCRD-CMT_BPSI-SCORECARD` plus our 5 added tables; `sub_ldgr` contains `SUB_LDGR-EBBS-FPSLPL_EGLEX_AE` plus our new services. Overview must show no merge conflicts.

## 9. ADO has NO "resolve conflicts" button -> clean NEW branch + NEW PR from current main (21 Dec)
Why this is safe: the new branch is made from today's `catalyst/main`, so it can have no conflicts. `merge3.py --all` compares EVERY file we changed against today's main:
files main did not touch are copied as they are; files main also changed are merged and verified; anything unsafe is listed and NOT copied.
Old PR #18097663 is abandoned afterwards (history stays, it just is not merged).

### 9a. Download today's main (ADO web UI, laptop)
1. ADO -> Repos -> Files -> branch `catalyst/main` -> go to folder `ansible/project_files/non_prod_dags`.
2. Click `...` on that folder -> Download as Zip. (If you only see "Download" for the whole repo, use that and tell me.)
3. WinSCP (Binary): upload the zip to `test_mayank/`. Do not rename it, example below uses `main_zip.zip`; change the name if yours differs.

### 9b. Unzip on the server (no unzip needed, Python does it)
```
cd /CTRLFW/FDP/dev/ingestion/scripts/test_mayank
ls -l *.zip
python3 -m zipfile -e main_zip.zip main_all
ls main_all
```
`ls main_all` must show a folder (probably `non_prod_dags`) or the `dag_config...` folders directly. Both are fine, the tool finds them.

### 9c. Run the all-files merge (copy the NEW merge3.py from GitHub to the server first, overwrite the old one)
```
python3 merge3.py repo_dags repo_r2 main_all upload_new --all --auto
```
`upload_new` must NOT exist yet (the tool refuses a non-empty folder). Read the SUMMARY at the end:
- `MINE_ONLY`, `NEW_FILE`, `MERGED` = files copied to `upload_new` (ready to upload). Expected total about 54 (the 54 files of round 2); `MERGED` should list `prty_intg` and `sub_ldgr` (and maybe more, if others changed main meanwhile).
- `ALREADY_ON_MAIN` = main already has exactly our version, nothing to upload for it.
- Anything under `CONFLICT`, `FAILED`, `ERROR`, `DELETED_ON_MAIN`, `ADDED_IN_BOTH` = NOT copied. The last line then says `FILES NEEDING ATTENTION`. STOP and send me the screenshot. Do not upload until it says `ALL OK`.

### 9d. Check JSON of everything to upload
```
find upload_new -name "*.json" | while IFS= read -r f; do python3 -c "import json,sys; json.load(open(sys.argv[1]))" "$f" || echo "BAD $f"; done
find upload_new -name "*.json" | wc -l
```
No `BAD` line, and the count equals the number printed in `FILES READY TO UPLOAD`.

### 9e. Create the new branch (ADO web UI)
Repos -> Branches -> New branch -> Name: `feature/18097663_DAG_SYNC_V2` -> Based on: `catalyst/main` -> Create.

### 9f. Upload folder by folder to the NEW branch
WinSCP (Binary): download `test_mayank/upload_new/` to the laptop. Then for each folder in it (`dag_config`, `dag_config_monthly`, `dag_config_USLRR`, `dag_config_kedw`):
ADO -> Files -> branch `feature/18097663_DAG_SYNC_V2` -> `ansible/project_files/non_prod_dags/<folder>/product/` -> `...` -> Upload file(s) -> select all files from the same folder on the laptop -> Commit.
Same as round 2 (4 uploads). Files with the same name replace the old ones.

### 9g. Raise the new PR
Pull requests -> New pull request -> source `feature/18097663_DAG_SYNC_V2` -> target `catalyst/main` -> title `DAG_SYNC_BETWEEN_UAT_PRD1` -> link work item 18097663 -> add reviewers `ADO-51282-Engineer-review`, `Rajan Gunasekaran`, and Zilesh -> Create.
Overview must show NO merge conflicts. Files tab: check `prty_intg` has `SCRCRD-CMT_BPSI-SCORECARD` + our 5 tables, and `sub_ldgr` has `SUB_LDGR-EBBS-FPSLPL_EGLEX_AE` + our new services.
Then abandon old PR #18097663 (Overview -> `...` -> Abandon) and add a comment in the new PR: "Replaces #18097663 (conflicts with main)".

## 9-ALT. NO zip download: new branch from main, only check the files main changed (21 Dec) - USE THIS INSTEAD OF 9a-9c
Main changed these dependency configs after 9 Dec: sub_ldgr, grp_emp_rltd (10 Dec), subl_pebal_coa_recon (11, 15 Dec), scrcrd, prty_intg, rm_lmt (16 Dec), revn_ebbs, sub_ldgr (17 Dec).
prty_intg and sub_ldgr are already merged (merged_r2). Check the rest only if they are in our 54 files.

### A1. Server: which of them are in our 54 files
```
cd /CTRLFW/FDP/dev/ingestion/scripts/test_mayank
find upload_r2 -name "*.json" | grep -E "revn_ebbs|rm_lmt|scrcrd|subl_pebal|grp_emp" | sed 's#^upload_r2/##' | sort | tee few.txt
```
Empty output = none of them is ours = go straight to A4 (nothing more to check).

### A2. Download ONLY those files from catalyst/main
ADO -> Files -> branch `catalyst/main` -> `ansible/project_files/non_prod_dags/<folder>/product/<file>` -> `...` -> Download.
WinSCP (Binary) -> `test_mayank/main_few/<folder>/product/<file>` (same folder and file name as in few.txt). Create folders first, example:
```
mkdir -p main_few/dag_config/product main_few/dag_config_monthly/product main_few/dag_config_USLRR/product main_few/dag_config_kedw/product
```

### A3. Merge check of only these files (needs the NEW merge3.py)
```
python3 merge3.py repo_dags repo_r2 main_few merged_few $(cat few.txt) --auto
```
- `THEIRS UNCHANGED` = main did not change it after our base, our file is safe, upload the one from upload_r2.
- `MERGED OK` = main changed it too; upload the file from `merged_few/<folder>/product/` INSTEAD of the upload_r2 one.
- `CONFLICTS` / `VERIFY FAILED` = STOP, send screenshot, upload nothing.

### A4. New branch, upload, new PR
1. ADO -> Repos -> Branches -> New branch -> `feature/18097663_DAG_SYNC_V2`, based on `catalyst/main`.
2. Laptop files to upload = the 54 files of upload_r2 with these replaced: daily `prty_intg` and `sub_ldgr` from `merged_r2/dag_config/product/` (merged ones), plus any `MERGED OK` files from A3.
3. Upload folder by folder to the new branch under `ansible/project_files/non_prod_dags/<folder>/product/`: dag_config, dag_config_monthly, dag_config_USLRR, dag_config_kedw (Upload file(s) -> Commit).
4. New PR: source V2 -> target `catalyst/main`, title `DAG_SYNC_BETWEEN_UAT_PRD1`, work item 18097663, reviewers Zilesh, `ADO-51282-Engineer-review`, Rajan Gunasekaran. Overview must show NO merge conflicts.
5. Abandon old PR #18097663 (Overview -> `...` -> Abandon). Comment in the new PR: "Replaces #18097663 (conflicts with main)".

### A1 RESULT (21 Dec): 2 of our files were also changed on main -> do A2/A3 for exactly these
`few.txt` = `dag_config/product/scrcrd_dependency_config.json` and `dag_config/product/subl_pebal_coa_recon_dependency_config.json` (both DAILY). No other file needs a check.
1. Server:
```
cd /CTRLFW/FDP/dev/ingestion/scripts/test_mayank
mkdir -p main_few/dag_config/product
```
2. ADO -> Files -> branch `catalyst/main` -> `ansible/project_files/non_prod_dags/dag_config/product/` -> for EACH of the 2 files: `...` -> Download.
3. WinSCP (Binary): upload both into `test_mayank/main_few/dag_config/product/`. Check:
```
ls -l main_few/dag_config/product
```
4. Merge check:
```
python3 merge3.py repo_dags repo_r2 main_few merged_few $(cat few.txt) --auto
```
Read per file: `THEIRS UNCHANGED` = upload our file from upload_r2 as is. `MERGED OK` = upload the file from `merged_few/dag_config/product/` instead. `CONFLICTS` / `VERIFY FAILED` = STOP and send the screenshot.
5. Then A4 (new branch, upload, new PR).

### A3 RESULT (21 Dec): scrcrd and subl_pebal_coa_recon both MERGED OK (main changed them too). Build the FINAL upload folder
Final set = the 54 files of `upload_r2`, with these 4 DAILY files replaced by the merged ones:
`prty_intg`, `sub_ldgr` (from merged_r2) and `scrcrd`, `subl_pebal_coa_recon` (from merged_few). All other 50 files are safe as they are (main did not change them after our base).
```
cd /CTRLFW/FDP/dev/ingestion/scripts/test_mayank
rm -rf upload_final
cp -r upload_r2 upload_final
cp merged_r2/dag_config/product/prty_intg_dependency_config.json upload_final/dag_config/product/
cp merged_r2/dag_config/product/sub_ldgr_dependency_config.json upload_final/dag_config/product/
cp merged_few/dag_config/product/scrcrd_dependency_config.json upload_final/dag_config/product/
cp merged_few/dag_config/product/subl_pebal_coa_recon_dependency_config.json upload_final/dag_config/product/
```
Check (all 4 must print `same`, count must be 54, no `BAD` line):
```
for f in prty_intg sub_ldgr; do cmp -s merged_r2/dag_config/product/${f}_dependency_config.json upload_final/dag_config/product/${f}_dependency_config.json && echo "same $f" || echo "DIFFERENT $f"; done
for f in scrcrd subl_pebal_coa_recon; do cmp -s merged_few/dag_config/product/${f}_dependency_config.json upload_final/dag_config/product/${f}_dependency_config.json && echo "same $f" || echo "DIFFERENT $f"; done
find upload_final -name "*.json" | while IFS= read -r f; do python3 -c "import json,sys; json.load(open(sys.argv[1]))" "$f" || echo "BAD $f"; done
find upload_final -name "*.json" | wc -l
ls upload_final
```
Then WinSCP (Binary): download the WHOLE folder `test_mayank/upload_final/` to the laptop (use a NEW laptop folder, do not mix with the old upload files) and do A4: new branch `feature/18097663_DAG_SYNC_V2` from `catalyst/main`, upload the 4 folders from `upload_final`, new PR.

## A5. FIX (21 Dec): new PR !3797121 shows scrcrd -8 +4 (must be -4 +4) = old unmerged file was uploaded. Re-upload the 4 merged files
The 4 merged DAILY files: prty_intg, sub_ldgr, scrcrd, subl_pebal_coa_recon. Re-upload all 4 fresh from the server.
1. Server (puts the 4 into one small folder and prints sizes + checksums):
```
cd /CTRLFW/FDP/dev/ingestion/scripts/test_mayank
rm -rf upload_fix4
mkdir upload_fix4
for f in prty_intg sub_ldgr scrcrd subl_pebal_coa_recon; do cp upload_final/dag_config/product/${f}_dependency_config.json upload_fix4/; done
ls -l upload_fix4
md5sum upload_fix4/*
echo "--- OLD scrcrd (upload_r2) - merged one above must be BIGGER:"
ls -l upload_r2/dag_config/product/scrcrd_dependency_config.json
```
2. WinSCP (Binary): download the folder `upload_fix4` into a NEW EMPTY laptop folder. In Windows, check the size of each of the 4 files = the byte size shown by `ls -l` (scrcrd must be bigger than the old one).
3. ADO -> branch `feature/18097663_DAG_SYNC_V2` -> `ansible/project_files/non_prod_dags/dag_config/product/` -> `...` -> Upload file(s) -> select the 4 files -> Commit (they replace the old ones; the PR updates by itself).
4. PR !3797121 -> Files tab, expected diff of each file vs main:
   - `scrcrd_dependency_config.json`: **-4 +4**, and NO red lines at the bottom of the file
   - `subl_pebal_coa_recon_dependency_config.json`: **-6 +6**
   - `prty_intg_dependency_config.json`: small (about -1 +1), it must still contain `SCRCRD-CMT_BPSI-SCORECARD` with our 5 added tables
   - `sub_ldgr_dependency_config.json`: no red lines for `SUB_LDGR-EBBS-FPSLPL_EGLEX_AE` (main's service must still be there)
   If any file shows red lines that are not ours, STOP and send the screenshot.

## A6. FIX (21 Dec 17:15): commit 89c009f6 (5:12 pm) put the 4 USLRR files (acct, pe_bal, sub_ldgr, trd) into the DAILY folder and overwrote the daily ones. The 4 merged fix files were NOT uploaded.
Re-upload 7 correct DAILY files from `upload_final/dag_config/product/`: prty_intg, sub_ldgr, scrcrd, subl_pebal_coa_recon (merged ones) + acct, pe_bal, trd (daily versions).
1. Server:
```
cd /CTRLFW/FDP/dev/ingestion/scripts/test_mayank
rm -rf upload_fix7
mkdir upload_fix7
for f in prty_intg sub_ldgr scrcrd subl_pebal_coa_recon acct pe_bal trd; do cp upload_final/dag_config/product/${f}_dependency_config.json upload_fix7/ || echo "MISSING $f"; done
ls -l upload_fix7
echo "--- USLRR versions (same names, must have DIFFERENT sizes - these must NOT go to the daily folder):"
ls -l upload_final/dag_config_USLRR/product/
echo "--- expected diff of acct/pe_bal/trd vs base (compare with the PR Files tab):"
for f in acct pe_bal trd; do a=$(diff repo_dags/dag_config/product/${f}_dependency_config.json upload_fix7/${f}_dependency_config.json | grep -c '^<'); b=$(diff repo_dags/dag_config/product/${f}_dependency_config.json upload_fix7/${f}_dependency_config.json | grep -c '^>'); echo "$f -$a +$b"; done
```
2. WinSCP (Binary): download `upload_fix7` into a NEW EMPTY laptop folder (not the old ones). Check in Windows that the 7 sizes equal the `ls -l` bytes.
3. ADO -> branch `feature/18097663_DAG_SYNC_V2` -> `ansible/project_files/non_prod_dags/dag_config/product/` (the folder path must END in `dag_config/product`, NOT dag_config_USLRR) -> `...` -> Upload file(s) -> select all 7 -> Commit.
4. In the new commit page (PR -> Commits -> top commit) check the 7 files are listed, and `acct_dependency_config.json` shows about +1267 -39 (the reverse of the bad commit).
5. PR Files tab, Ctrl+F5: scrcrd must be -4 +4 (no red lines at the bottom), subl_pebal_coa_recon -6 +6; acct/pe_bal/trd must match the numbers printed in step 1.
6. Also check the USLRR folder in the PR: the 4 files there (acct, pe_bal, sub_ldgr, trd) must contain `_USLRR` services (they must stay as they are).

## B. Show Zilesh every open difference (one Excel-readable file per decision) - 21 Dec
Uses `check_r2.csv` (the last compare of our final tree against PRD1). Read-only; writes only the new folder `zilesh_report`.
1. Copy `zilesh_report.py` from GitHub to the server (`test_mayank`).
2. Server:
```
cd /CTRLFW/FDP/dev/ingestion/scripts/test_mayank
python3 zilesh_report.py check_r2.csv zilesh_report2
ls -l zilesh_report2
cat zilesh_report2/0_summary.txt
```
Expected counts: file 1 = 3 rows (the held PRD1 mistakes); rename files 2a + 2b together = the 483 service rows / 719 tables (2a = PRD1 name has DF or EGLEX, decided: keep PRD1 name; 2b = still for Zilesh); file 3 = 23 rows; file 4 = 1 row (ecl_prvsn_rtl run_on_days 26 vs 01).
3. WinSCP (Binary): download the folder `zilesh_report2` to the laptop. Open the 4 `.csv` files in Excel (columns: file, service, UAT value, PRD1 value).
4. Send them to Zilesh (Teams/email attachment) together with the PR link. Do NOT put these files in GitHub (they contain office table and service names).
What each file answers for Zilesh:
- `1_held_PRD1_tables.csv` - PRD1 tables with no UAT equivalent (the 3 known PRD1 mistakes): add them or not?
- `2a_rename_KEEP_PRD1.csv` - renames where the PRD1 name has DF or EGLEX: decided, UAT will use the PRD1 name (for information only).
- `2b_rename_needs_decision.csv` - the other renames, UAT table next to PRD1 table: should UAT adopt the PRD1 names?
- `3_partition_details.csv` - which partition_details value is right (the `note` column flags GB/MY mistakes in UAT)?
- `4_other_fields.csv` - monthly `run_on_days`: 26 (UAT) or 01 (PRD1)?

### B-ASK. What to ask Zilesh (in this order)
1. Show 3 example rows from `2a_rename_KEEP_PRD1.csv`. Ask: PRD1 name has DF or EGLEX - should UAT use the PRD1 name for all of these?
2. Ask: does the rule apply to every table with DF or EGLEX in the name, or only some?
3. Show 3 rows from `2b_rename_needs_decision.csv`. Ask: keep UAT names or move to PRD1 names?
4. Ask about the held row `PRTY_RTNG-EBBS-MASTCRG_EGLEX_NP` (has EGLEX but is a known PRD1 mistake): keep or skip?
Note his 3 answers; then the apply script is written.

---

## C. Round 3 - Zilesh's 22 Dec points (KEDW/MONTHLY, 2a+2b names, MASTCRG_DE to USLRR, sub_ldgr check)

Zilesh's decisions (Teams, 22 Dec):
1. KEDW service also in MONTHLY -> remove it from MONTHLY. (Same for USLRR service also in DAILY -> remove from DAILY.)
2. Rename files 2a and 2b: copy the PRD1 table names straight into UAT.
3. `PRTY_RTNG-EBBS-MASTCRG_DE` must be added to the USLRR dag.
4. DAILY `sub_ldgr`: are the services we removed present in USLRR or any other dag?

Copy these from GitHub `uat_prd1_sync/` to the server folder `test_mayank` (overwrite if they exist): `r3_check.py`, `apply_renames.py`, `diff_counts.py`.
(`remove_services.py`, `add_services.py`, `collect_changed.py`, `zilesh_report.py`, `dag_diff.py` are already there.)

### C1. Build `repo_r3` = what the PR holds today (new folder, must not exist)
```
cd /CTRLFW/FDP/dev/ingestion/scripts/test_mayank
cp -r repo_r2 repo_r3
cp -r upload_final/. repo_r3/
python3 collect_changed.py repo_r3 repo_r2 chk_r3_vs_r2
```
Expected: exactly `4 file(s) copied` (the 4 merged daily files: prty_intg, sub_ldgr, scrcrd, subl_pebal_coa_recon). Any other number = STOP, send screenshot.

### C2. Read-only check (answers points 1, 4 and looks up point 3). Send me the screenshot of this output.
```
python3 r3_check.py repo_r3 airflow_home_prd1 repo_dags r3_report PRTY_RTNG-EBBS-MASTCRG_DE
ls r3_report
```
How to read it:
- `KEDW also in MONTHLY: N -> remove from MONTHLY: a | HOLD: b` - `a` are removed in C3; `b` are services PRD1 itself keeps in MONTHLY = Zilesh must decide (file `r3_report/hold_kedw_monthly.csv`).
- Same for `USLRR also in DAILY` (removed from DAILY in C3, hold file `hold_uslrr_daily.csv`).
- `DAILY sub_ldgr` block = answer to point 4. `NOT ANYWHERE in UAT` must be 0. File for Zilesh: `r3_report/sub_ldgr_removed.csv` (service, where it is in UAT now, where PRD1 has it).
- The last block ends with an `ACTION:` line for MASTCRG_DE. Use the matching branch in C4.

### C3. Remove the overlaps (skip a line if its csv has 0 rows)
```
cp -r repo_r3 repo_r3b
python3 remove_services.py repo_r3b r3_report/rm_monthly.csv out_r3_rm_monthly
[ -d out_r3_rm_monthly ] && cp -r out_r3_rm_monthly/. repo_r3b/
python3 remove_services.py repo_r3b r3_report/rm_daily.csv out_r3_rm_daily
[ -d out_r3_rm_daily ] && cp -r out_r3_rm_daily/. repo_r3b/
```
Wanted: only `OK` lines and `FILES NEEDING CHECK: 0` both times. `CHECK ... would leave product empty` = send screenshot (PRD1 keeps that product empty, then PRD1 file is copied instead, see section 4).

### C4. Add MASTCRG_DE to USLRR - use ONLY the branch that matches the ACTION line of C2
- `ACTION: ADD ...`
```
python3 add_services.py repo_r3b airflow_home_prd1 out_r3_add r3_report/add_PRTY_RTNG-EBBS-MASTCRG_DE.txt
cp -r out_r3_add/. repo_r3b/
```
  Wanted: `OK ... +1 services json_equal=True removed_lines=0 trailing_spaces=0` and `FILES NEEDING CHECK: 0`.
- `ACTION: COPY FILE ...` (UAT has no USLRR prty_rtng file at all)
```
cp airflow_home_prd1/dag_config_USLRR/product/prty_rtng_dependency_config.json repo_r3b/dag_config_USLRR/product/
```
- `ACTION: NONE` = already there, nothing to do. `ACTION: STOP` = send screenshot.

### C5. Copy the PRD1 table names (2a + 2b) into UAT
```
python3 apply_renames.py repo_r3b zilesh_report2/2a_rename_KEEP_PRD1.csv zilesh_report2/2b_rename_needs_decision.csv out_r3_ren
cp -r out_r3_ren/. repo_r3b/
```
Wanted: every file line `OK ... json_equal=True -N +N`, `FILES NEEDING CHECK: 0`.
`services skipped (not in file)` > 0 is fine: those services were removed in C3 (list in `renames_skipped.csv`).
Safe to run twice (second run says `nothing to change`).

### C6. Verify against PRD1 (read-only, new output names)
```
python3 dag_diff.py repo_r3b airflow_home_prd1 > check_r3.csv
python3 zilesh_report.py check_r3.csv zilesh_report3
cat zilesh_report3/0_summary.txt
python3 r3_check.py repo_r3b airflow_home_prd1 repo_dags r3_report_after PRTY_RTNG-EBBS-MASTCRG_DE
```
Expected: `2a` = 0 and `2b` = 0 table pairs; held rows 3 (or fewer); `3_partition_details` 23 (open for Zilesh);
in the second check `remove from MONTHLY: 0`, `remove from DAILY: 0` and `ACTION: NONE`.

### C7. Collect only what changed in round 3 and check it
```
python3 collect_changed.py repo_r3b repo_r3 upload_r3
find upload_r3 -name '*.json' | while read f; do python3 -c 'import json,sys; json.load(open(sys.argv[1]))' "$f" 2>/dev/null || echo "BAD $f"; done; echo "checked: $(find upload_r3 -name '*.json' | wc -l)"
python3 diff_counts.py upload_r3 repo_dags main_latest main_few
```
Wanted: no `BAD` line. `diff_counts` prints the `-removed +added` numbers the PR Files tab must show for each file.

### C8. Upload to the PR branch `feature/18097663_DAG_SYNC_V2` (ADO web UI)
1. Safety check first: ADO -> Repos -> Commits -> branch `catalyst/main` -> any commit after 21 Dec 17:00 that touched `ansible/project_files/non_prod_dags`? If yes, and it touched a file that is in `upload_r3`, STOP and send me the file name (uploading would overwrite main's change).
2. WinSCP (Binary): download the folder `upload_r3`. In ADO open `ansible/project_files/non_prod_dags/<folder>/product/` on the branch -> `...` -> Upload file(s) -> select ALL files of the same folder name from `upload_r3` -> Commit. Once per folder that exists in `upload_r3`.
3. Open the PR -> Files. Each changed file must show the same `-x +y` as `diff_counts` printed. A different number = STOP, send screenshot.

### C-RESULT (22 Dec 15:50): C1 and C2 ran
- C1: `4 file(s) copied` (prty_intg, scrcrd, sub_ldgr, subl_pebal_coa_recon) - correct.
- Point 1: KEDW also in MONTHLY = 0, USLRR also in DAILY = 0 -> nothing to remove. C3 is NOT needed.
- Point 4: DAILY sub_ldgr: 5 services removed vs original; all 5 are in UAT USLRR; NOT ANYWHERE = 0; PRD1 daily sub_ldgr has none of them. File for Zilesh: `r3_report/sub_ldgr_removed.csv`.
- Point 3: `PRTY_RTNG-EBBS-MASTCRG_DE` is already in UAT USLRR `prty_rtng` with the same dependencies and partition_details as PRD1 (ACTION: NONE). C4 is NOT needed.
- Only the renames (point 2) are left. Run each line below ONE AT A TIME (paste, Enter, wait):
```
cp -r repo_r3 repo_r3b
```
```
python3 apply_renames.py repo_r3b zilesh_report2/2a_rename_KEEP_PRD1.csv zilesh_report2/2b_rename_needs_decision.csv out_r3_ren
```
```
cp -r out_r3_ren/. repo_r3b/
```
Wanted: every file line `OK ... json_equal=True -N +N` and `FILES NEEDING CHECK: 0`. Then C6, C7, C8.
- Optional check (is it in the DEPLOYED UAT folder too?): `python3 r3_check.py airflow_home_uat airflow_home_prd1 repo_dags r3_report_uat PRTY_RTNG-EBBS-MASTCRG_DE`

### C-SUMMARY (22 Dec) - answers to Zilesh's 4 points

| Zilesh's point | Result |
|---|---|
| 1. KEDW services also in MONTHLY (and USLRR also in DAILY) | 0 found in both. Nothing to remove. C3 not needed. |
| 2. Rename files 2a and 2b | Copy the PRD1 table names into UAT: `apply_renames.py` (steps below). |
| 3. `PRTY_RTNG-EBBS-MASTCRG_DE` in USLRR | Already in UAT USLRR `prty_rtng`, same dependencies and partition_details as PRD1. C4 not needed. |
| 4. Daily `sub_ldgr` removed services | 5 removed vs the original. All 5 are in UAT USLRR, none missing anywhere, PRD1 daily `sub_ldgr` has none of them. File: `r3_report/sub_ldgr_removed.csv`. |

Reply to Zilesh (Teams):
"Checked on UAT: 1) No KEDW service is in monthly, and no USLRR service is in daily. 0 overlaps, nothing to remove. 2) Daily sub_ldgr: 5 services were removed vs the original. All 5 are present in USLRR sub_ldgr, none are missing, and PRD1 daily sub_ldgr doesn't have them. 3) PRTY_RTNG-EBBS-MASTCRG_DE is already in UAT USLRR prty_rtng, same values as PRD1. 4) I'm applying the PRD1 table names from 2a and 2b now."
(If he wants proof for point 2, send him `r3_report/sub_ldgr_removed.csv`.)

Renames - run ONE line at a time (paste, Enter, wait):
1. `cp -r repo_r3 repo_r3b`
2. `python3 apply_renames.py repo_r3b zilesh_report2/2a_rename_KEEP_PRD1.csv zilesh_report2/2b_rename_needs_decision.csv out_r3_ren`
3. Only if step 2 ends with `FILES NEEDING CHECK: 0`: `cp -r out_r3_ren/. repo_r3b/`
Send the screenshot of step 2, then continue with C6, C7, C8.

If Zilesh says `MASTCRG_DE` is still missing, the deployed UAT folder may differ from the repo. Check:
`python3 r3_check.py airflow_home_uat airflow_home_prd1 repo_dags r3_report_uat PRTY_RTNG-EBBS-MASTCRG_DE`

Lesson (22 Dec): two commands pasted together became one broken line (`chk_r3_vs_r2python3 ...`). Paste each command on its own and wait for it to finish.

### C5-RESULT (22 Dec 16:10): renames applied OK -> now run C6-STEPS (one line at a time)
`apply_renames.py` result: 16 files OK, 483 services, 720 tables renamed, services skipped 0, FILES NEEDING CHECK 0.

### C6-STEPS (replaces C6; paste ONE line, press Enter, wait for it to finish, then the next)
1. Bring the renamed files into `repo_r3b`:
```
cp -r out_r3_ren/. repo_r3b/
```
2. Compare with PRD1 (read-only):
```
python3 dag_diff.py repo_r3b airflow_home_prd1 > check_r3.csv
```
3. Rebuild the report for Zilesh (new folder name, must not exist):
```
python3 zilesh_report.py check_r3.csv zilesh_report3
```
4. Show the counts - send the screenshot of this one:
```
cat zilesh_report3/0_summary.txt
```
Expected: `2a` 0 pairs, `2b` 0 pairs, `1_held` 3 rows, `3_partition_details` 23 rows, `4_other_fields` 1 row.
If yes: go to C7 (collect `upload_r3`) and C8 (upload to the PR branch).

### C6-RESULT (22 Dec 16:14): verified - renames done
`zilesh_report3/0_summary.txt`: 2a = 0, 2b = 0 (all renames now match PRD1), held 3, partition_details 23, other fields 1. As expected.
The 3 held rows, the 23 partition differences and the 1 `run_on_days` row are the only open items for Zilesh.

### C7-STEPS (replaces C7; ONE line at a time, wait for each)
1. Collect what changed in round 3 (new folder, must not exist):
```
python3 collect_changed.py repo_r3b repo_r3 upload_r3
```
Expected: `16 file(s) copied to upload_r3` (15 in `dag_config/product`, 1 in `dag_config_USLRR/product`).
2. Check every file is valid JSON (no `BAD` line, `checked: 16`):
```
find upload_r3 -name '*.json' | while read f; do python3 -c 'import json,sys; json.load(open(sys.argv[1]))' "$f" 2>/dev/null || echo "BAD $f"; done; echo "checked: $(find upload_r3 -name '*.json' | wc -l)"
```
3. Numbers the PR Files tab must show later:
```
python3 diff_counts.py upload_r3 repo_dags main_latest main_few
```
(CORRECTION 22 Dec: the rename-only numbers listed below are NOT what the PR will show. `diff_counts` is cumulative against the original repo copy - it also contains the earlier rounds' changes. Use the table in C7-RESULT instead.)
Old (wrong) note: for the 13 files that are NEW to the PR the numbers must equal the rename output: acct_bal -20 +20, acct_lmt_rltd -47 +47, actvt_lmt -24 +24, prty -21 +21, prty_rtng -7 +7, prvsn -32 +32, acct_cltrl_rltd -1 +1, acct_prvsn_rltd -1 +1, acct_spl -2 +2, ldgr_bal -88 +88, prty_spl -2 +2, src_ldgr -177 +177, USLRR exchng_rt -2 +2.
3 files are already in the PR (acct, sub_ldgr, subl_pebal): their numbers are the old PR numbers plus this round's (acct -31 +31 more; sub_ldgr -25 +25 more; subl_pebal -3 +3 more).
Send me the screenshot of lines 1 and 3 before you upload (C8).

### C7-RESULT (22 Dec 16:15): 16 files copied, all valid JSON (`checked: 16`, no BAD line)
`diff_counts` numbers = what the PR Files tab must show for each file AFTER the upload (cumulative: earlier rounds + renames; the last two are against main):

| File (all in `dag_config/product` unless noted) | PR must show |
|---|---|
| acct_bal | -22 +30 |
| acct_cltrl_rltd | -2 +6 |
| acct | -51 +51 |
| acct_lmt_rltd | -53 +157 |
| acct_prvsn_rltd | -1 +5 |
| acct_spl | -2 +2 |
| actvt_lmt | -38 +66 |
| ldgr_bal | -88 +92 |
| prty | -38 +74 |
| prty_rtng | -12 +12 |
| prty_spl | -2 +2 |
| prvsn | -47 +79 |
| src_ldgr | -179 +191 |
| sub_ldgr (vs main) | -79 +111 |
| subl_pebal_coa_recon (vs main) | -8 +8 |
| `dag_config_USLRR/product/exchng_rt` | -2 +6 |

### C7-CHECK (22 Dec): is every changed file covered by the PR? (read-only, ONE line at a time)
Some of the 16 files differ from the original by more than the renames (earlier rounds), so first prove that no changed file is left out of the PR.
1. All files that differ from the original repo copy (new folder, must not exist):
```
python3 collect_changed.py repo_r3b repo_dags chk_all_vs_base
```
2. Sort each into a group (PR = `upload_final`, this round = `upload_r3`):
```
(cd chk_all_vs_base && find . -name '*.json' | sed 's#^\./##' | sort) | while read f; do if [ -f "upload_r3/$f" ] && [ -f "upload_final/$f" ]; then echo "UPDATED_AGAIN $f"; elif [ -f "upload_r3/$f" ]; then echo "NEW_TO_PR $f"; elif [ -f "upload_final/$f" ]; then echo "SAME_AS_PR $f"; else echo "MISSING_IN_PR $f"; fi; done > pr_coverage.txt
```
3. Counts per group:
```
cut -d' ' -f1 pr_coverage.txt | sort | uniq -c
```
4. Must print `none missing`:
```
grep MISSING pr_coverage.txt || echo "none missing"
```
`MISSING_IN_PR` = a changed file that is neither in the PR nor in `upload_r3` -> STOP and send the screenshot.
Then C8 (upload all 16 files of `upload_r3`).

### C7-CHECK-RESULT (22 Dec 16:19): FOUND A GAP - the PR is missing 14 files (this is why Zilesh's points 1 and 3 came up)
`chk_all_vs_base` = 73 files differ from the original repo copy. Groups: `SAME_AS_PR` 43, `UPDATED_AGAIN` 11, `NEW_TO_PR` 5, `MISSING_IN_PR` 14 (43 + 11 = the 54 files in the PR; 11 + 5 = the 16 of `upload_r3`).
The 14 MISSING files are changes from round 1 that the new PR never got (the new branch only received the 54 files of round 2):
- KEDW (4): actvt_lmt, prty, prvsn, vol  -> services added to KEDW are in the PR only for 2 of 6 KEDW files
- MONTHLY (5): acct_cltrl_rltd, actvt_lmt, prty, prvsn, vol  -> the matching removals from MONTHLY are not in the PR (= Zilesh's point 1)
- DAILY (3): exchng_rt, prty_sts_dtl, sub_ldgr_trd_rltd
- USLRR (2): actvt_lmt, prty_rtng  -> `prty_rtng` holds `PRTY_RTNG-EBBS-MASTCRG_DE` (= Zilesh's point 3)
So the repo tree was right, but the PR did not contain these files. FIX = upload these 14 together with the 16 of round 3 = 30 files.
After the upload the PR must show 73 changed files: daily 44, monthly 16, USLRR 7, KEDW 6.
DO NOT send the earlier Teams reply for points 1 and 3 ("0 overlaps, nothing to remove" / "already in USLRR"). Use the corrected reply at the end of C7B.

### C7B-STEPS (ONE line at a time) - build `upload_r3all` = the 16 files + the 14 missing files
1. List the 14:
```
grep MISSING_IN_PR pr_coverage.txt | cut -d' ' -f2 > missing14.txt
```
2. Must print `14 missing14.txt`:
```
wc -l missing14.txt
```
3. Start from the 16 of round 3 (new folder, must not exist):
```
cp -r upload_r3 upload_r3all
```
4. Add the 14 (copied from `repo_r3b`):
```
while read f; do mkdir -p "upload_r3all/$(dirname "$f")"; cp "repo_r3b/$f" "upload_r3all/$f"; done < missing14.txt
```
5. Must print `30`:
```
find upload_r3all -name '*.json' | wc -l
```
6. Valid JSON (no `BAD`, `checked: 30`):
```
find upload_r3all -name '*.json' | while read f; do python3 -c 'import json,sys; json.load(open(sys.argv[1]))' "$f" 2>/dev/null || echo "BAD $f"; done; echo "checked: $(find upload_r3all -name '*.json' | wc -l)"
```
7. The numbers the PR must show for each of the 30 files:
```
python3 diff_counts.py upload_r3all repo_dags main_latest main_few
```
Send me the screenshots of 5, 6 and 7. Then C8-STEPS below.

### C8-STEPS (replaces C8) - upload the 30 files of `upload_r3all` to the PR branch `feature/18097663_DAG_SYNC_V2`
1. Safety check: ADO -> Repos -> Commits -> branch `catalyst/main` -> any commit after 21 Dec 17:00 that touched `ansible/project_files/non_prod_dags`? If one touched a file that is in `upload_r3all`, STOP and send me the file name.
2. WinSCP (Binary): download the folder `upload_r3all` to the laptop.
3. ADO -> branch `feature/18097663_DAG_SYNC_V2` -> `ansible/project_files/non_prod_dags/<folder>/product/` -> `...` -> Upload file(s) -> select ALL files of the same folder name from `upload_r3all` -> Commit. Do the folders ONE AT A TIME and check the file count of each:
   - `dag_config` = 18 files
   - `dag_config_monthly` = 5 files
   - `dag_config_USLRR` = 3 files
   - `dag_config_kedw` = 4 files
4. Open the PR -> Files: the PR must show 73 changed files, and each file the same `-x +y` as `diff_counts` printed in C7B step 7. Send me the screenshots.

### Corrected Teams reply to Zilesh (send AFTER the upload in C8, not before)
"Zilesh, thanks for the review comments. 1) The services moved to KEDW were removed from monthly in my working copy, but the monthly files were missing from the PR (only part of my changes were uploaded). I have now uploaded them: 5 monthly files and 4 KEDW files. UAT now has 0 services that are in both KEDW and monthly. 2) PRTY_RTNG-EBBS-MASTCRG_DE is added in USLRR prty_rtng (it was also missing from the PR; uploaded now). USLRR and daily have 0 overlaps. 3) Daily sub_ldgr: 5 services were removed vs the original; all 5 are in USLRR sub_ldgr, none are missing. 4) 2a and 2b: the PRD1 table names are now copied into UAT (483 services, 16 files). The PR now has 73 changed files. Please re-review."

### C8-STEP1-RESULT (22 Dec 16:22): main safety check passed
`catalyst/main` Commits: the newest commit is Fri 18 Dec 1:42 pm (merged PR 3789185). Nothing new since 21 Dec 17:00.
Files main changed after our base: revn_ebbs, sub_ldgr, rm_lmt, prty_intg, scrcrd, subl_pebal_coa_recon. None of them is among the 14 missing files; `sub_ldgr` (daily) and `subl_pebal_coa_recon` are in `upload_r3all` but already contain main's changes (merged, compared against `main_latest` / `main_few`).
-> Uploading `upload_r3all` cannot overwrite a change of main. Continue with C7B-STEPS 1-7 (if not done yet), then C8-STEPS 2-4.

### C7B-RESULT (22 Dec 16:25): `upload_r3all` is ready - 14 listed, 30 files, `checked: 30`, no BAD line
Numbers the PR Files tab must show after the upload (from `diff_counts`; "main" = compared with the downloaded main file):

| Folder | File (`..._dependency_config.json`) | PR must show |
|---|---|---|
| dag_config (18) | acct_bal | -22 +30 |
| | acct_cltrl_rltd | -2 +6 |
| | acct | -51 +51 |
| | acct_lmt_rltd | -53 +157 |
| | acct_prvsn_rltd | -1 +5 |
| | acct_spl | -2 +2 |
| | actvt_lmt | -38 +66 |
| | exchng_rt | -4 +0 |
| | ldgr_bal | -88 +92 |
| | prty | -38 +74 |
| | prty_rtng | -12 +12 |
| | prty_spl | -2 +2 |
| | prty_sts_dtl | -0 +4 |
| | prvsn | -47 +79 |
| | src_ldgr | -179 +191 |
| | sub_ldgr (main) | -79 +111 |
| | sub_ldgr_trd_rltd | -0 +4 |
| | subl_pebal_coa_recon (main) | -8 +8 |
| dag_config_USLRR (3) | actvt_lmt | -1 +5 |
| | exchng_rt | -2 +6 |
| | prty_rtng | -0 +4 |
| dag_config_kedw (4) | actvt_lmt | -0 +15 |
| | prty | -0 +5 |
| | prvsn | -1 +11 |
| | vol | -1 +31 |
| dag_config_monthly (5) | acct_cltrl_rltd | -25 +1 |
| | actvt_lmt | -15 +0 |
| | prty | -5 +0 |
| | prvsn | -10 +1 |
| | vol | -33 +4 |

Note: daily `exchng_rt` -4 +0 and USLRR `exchng_rt` -2 +6 belong together (the service moved from DAILY to USLRR, no overlap).
Next: C8-STEPS 2, 3 and 4 (download `upload_r3all` with WinSCP, upload folder by folder, check the PR numbers above).

### C8-RESULT (22 Dec 16:34): upload done - the PR file tree is complete
PR Files tab now lists: KEDW 6, MONTHLY 16, USLRR 7, DAILY 44 = 73 changed files (as planned). Numbers seen so far: KEDW `vol` -1 +31 (expected -1 +31), KEDW `acct_cltrl_rltd` -1 +26 and KEDW `acct` -3 +8 (already in the PR before, unchanged this round).

### C9-STEPS (22 Dec) - finish the PR (browser only, no server commands)
1. Check 6 more diffs in PR -> Files (click the file, read `-x +y` in the header). All must match:
   - `dag_config_monthly/product/acct_cltrl_rltd` -25 +1
   - `dag_config_monthly/product/vol` -33 +4
   - `dag_config_USLRR/product/prty_rtng` -0 +4
   - `dag_config/product/exchng_rt` -4 +0
   - `dag_config/product/sub_ldgr` -79 +111
   - `dag_config_kedw/product/actvt_lmt` -0 +15
2. PR -> Overview: it must say `No merge conflicts`; look at the build status (Maven pipeline) - wait until it is green.
3. Reviewers (Overview -> Reviewers -> `+`): `ADO-51282-Engineer-review` (required), Rajan Gunasekaran, Zilesh Narendra Bagade.
4. Abandon the OLD PR #18097663 / !3774735: open it -> `...` -> Abandon, comment: `Replaces PR 3797121 (old PR had merge conflicts with main)`.
5. Send Zilesh the corrected Teams reply (end of C7B section above) with the PR link.
6. After the PR is approved and merged: deploy to UAT, then re-run the compare tool (`dag_diff.py`) as the final check.
Still open for Zilesh (not in this PR): the 3 held PRD1 rows, the 23 `partition_details` differences, `ecl_prvsn_rtl` `run_on_days` (26 vs 01), the 3 TSYS services (January).

### C10-VOL-CHECK (22 Dec 16:40) - monthly vol shows -30 +1 in PR (expected -33 +4)
PR checked so far: monthly acct_cltrl_rltd -25 +1 OK; USLRR exchng_rt -2 +6 OK; daily exchng_rt -4 OK; monthly vol -30 +1 DIFFERS (all 6 services removed, file left as empty VOL block).
Run ONE command on the server (folder test_mayank) and send me the screen:

    find upload_r3all -name 'vol_dependency_config.json' -path '*monthly*' -exec cat -A {} \;

Expected: about 5 short lines (`{`, `"VOL": {`, closing braces). Do NOT change anything in the PR until I reply.
Still to check in PR Files: USLRR prty_rtng -0 +4, daily sub_ldgr -79 +111, KEDW actvt_lmt -0 +15, then the Overview tab.

### C11-INGESTION-CHECK (22 Dec 16:45) - is the `Ingestion_KEDW_...` table (monthly ecl_expsr, -1 +1) really in PRD1?
Run ONE command in test_mayank and send me the screen. It prints, for each tree (PRD1, UAT, original repo copy), every `Ingestion_KEDW...` name found in ecl_expsr:

    grep -rno --include='ecl_expsr_dependency_config.json' 'Ingestion_KEDW[A-Za-z0-9_]*' airflow_home_prd1 airflow_home_uat repo_dags

How to read it: if airflow_home_prd1 lines show the name -> it is a PRD1 value (correct, nothing to do). If only airflow_home_uat / repo_dags show it and PRD1 does not -> do NOT change the PR yet, send me the screen.

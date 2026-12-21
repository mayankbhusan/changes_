# Email to Zilesh - UAT vs PRD1 DAG config sync (21 Dec)

Copy the text below into Outlook. Attach these 5 files from the `zilesh_report2` folder on your laptop:
`1_held_PRD1_tables.csv`, `2a_rename_KEEP_PRD1.csv`, `2b_rename_needs_decision.csv`, `3_partition_details.csv`, `4_other_fields.csv`
(Do NOT upload these CSV files to GitHub - they contain office table and service names.)
Replace `[PR link]` before sending.

---

**To:** Zilesh Narendra Bagade
**Cc:** Guna
**Subject:** UAT vs PRD1 DAG config sync - PR raised, need your decision on a few items

Hi Zilesh,

Following our discussion, I have compared the UAT and PRD1 dependency configs folder by folder (daily, monthly, USLRR and KEDW) and raised a PR to bring UAT in line with PRD1.

PR: [PR link]

**What the PR does**
- Adds the services that exist in PRD1 but were missing in UAT.
- Changes 54 files in total: 37 daily, 11 monthly, 4 USLRR and 2 KEDW.
- Keeps the rule we agreed: daily and USLRR do not overlap, and KEDW and monthly do not overlap.
- Leaves out the 3 TSYS services, as agreed with Guna and the BAs. We will revisit them in January.
- Empties the monthly files that are also empty in PRD1.
- The merge conflicts with main are resolved and the PR shows no conflicts. The build is still running.

**What I need from you**
I have attached one Excel-readable file per item, each with the UAT value next to the PRD1 value.

1. **Table names with DF or EGLEX (file 2a, 351 tables).**
   In PRD1 these tables have DF or EGLEX in the name, and UAT still has the older name. My plan is to keep the PRD1 name in UAT for all of them. Is that correct, and does it apply to every table with DF or EGLEX in the name?

2. **Other renamed tables (file 2b, about 370 rows).**
   The same tables exist in both environments, but PRD1 uses a different name (for example, the repeated country code is dropped). Should UAT move to the PRD1 names, or stay as it is?

3. **Tables that only PRD1 has (file 1, 3 rows).**
   These look like PRD1 mistakes (DTP_MY_* tables in the LN services, and one MASTCRG EGLEX NP table in IQ). I have not added them. The IQ one has EGLEX in its name, so please confirm whether to keep it or skip it.

4. **partition_details differences (file 3, 23 rows).**
   Which value is correct? A few UAT rows look wrong: GB services with country MY.

5. **Monthly run_on_days (file 4, 1 row).**
   ecl_prvsn_rtl runs on day 26 in UAT and day 01 in PRD1. Which one should we use?

I will not change anything for items 1 to 5 until you confirm. Once the PR is approved and merged, I will deploy to UAT, re-run the comparison and send you the result.

Please let me know if it is easier to go through this on a quick call.

Thanks and regards,
Mayank

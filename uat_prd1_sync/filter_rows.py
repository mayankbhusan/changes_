#!/usr/bin/env python3
"""
filter_rows.py - split a table-difference CSV into rows to APPLY and rows to HOLD.

HOLD = known PRD1 mistakes that Zilesh must decide on (never added silently):
  * any table containing  MASTCRG_EGLEX_NP
  * tables starting with  DTP_MY_  inside an LN service (service name has an LN token)
Only the offending TABLES are held; the other tables of the same row are kept.

Usage:
    python3 filter_rows.py <in.csv> <keep.csv> <hold.csv>
Example:
    python3 filter_rows.py swap_real_extra.csv swap_keep.csv swap_hold.csv
Input columns : file, service, tables_only_in_prd1, tables_only_in_uat
"""
import csv, re, sys

LN = re.compile(r'(^|[-_ ])LN($|[-_ ])')


def bad(service, table):
    if 'MASTCRG_EGLEX_NP' in table:
        return 'MASTCRG_EGLEX_NP (known PRD1 mistake)'
    if table.startswith('DTP_MY_') and LN.search(service.split(' > ')[-1]):
        return 'DTP_MY_* in LN service (known PRD1 mistake)'
    return None


def main():
    if len(sys.argv) != 4:
        print(__doc__)
        sys.exit(1)
    src, keep, hold = sys.argv[1:4]
    rows = list(csv.DictReader(open(src, newline='')))
    kept, held = [], []
    for r in rows:
        good, badt = [], []
        for t in [x for x in r['tables_only_in_prd1'].split(',') if x]:
            why = bad(r['service'], t)
            (badt if why else good).append((t, why))
        if good:
            kept.append(dict(r, tables_only_in_prd1=','.join(t for t, _ in good)))
        if badt:
            held.append(dict(r, tables_only_in_prd1=','.join(t for t, _ in badt), reason=badt[0][1]))
    fields = list(rows[0].keys()) if rows else ['file', 'service', 'tables_only_in_prd1', 'tables_only_in_uat']
    with open(keep, 'w', newline='') as fh:
        w = csv.DictWriter(fh, fieldnames=fields); w.writeheader(); w.writerows(kept)
    with open(hold, 'w', newline='') as fh:
        w = csv.DictWriter(fh, fieldnames=fields + ['reason']); w.writeheader(); w.writerows(held)
    print('input rows: %d | to APPLY: %d -> %s | HELD: %d -> %s' % (len(rows), len(kept), keep, len(held), hold))
    for h in held:
        print('HELD  %s | %s | %s | %s' % (h['file'], h['service'], h['tables_only_in_prd1'], h['reason']))


if __name__ == '__main__':
    main()

#!/usr/bin/env python3
"""
check_overlaps.py - read-only check of the services we ADDED to UAT.

For every service listed as ADDED in added_services_report.csv (and still present
in its own folder of <final_dir>) it looks for the same service key in the OTHER
dag_config folders (DAILY / MONTHLY / USLRR / KEDW) and shows what PRD1 has.

Usage:
    python3 check_overlaps.py <final_dir> <prd1_dir> <added_services_report.csv>

Example:
    python3 check_overlaps.py repo_final airflow_home_prd1 added_services_report.csv

Output: summary on screen + overlaps.csv
        (own, added_file, product, service, other, other_file, prd1_folders)
Expected when everything is clean:  FOUND IN ANOTHER FOLDER: 0
"""
import csv, glob, json, os, sys

FOL = {'dag_config': 'DAILY', 'dag_config_monthly': 'MONTHLY',
       'dag_config_USLRR': 'USLRR', 'dag_config_kedw': 'KEDW'}


def load(base):
    d = {}
    for fol, nm in FOL.items():
        for f in sorted(glob.glob('%s/%s/product/*_dependency_config.json' % (base, fol))):
            for prod, svcs in json.load(open(f)).items():
                for s in svcs:
                    d.setdefault(s, []).append((nm, os.path.basename(f), prod))
    return d


def main():
    if len(sys.argv) != 4:
        print(__doc__)
        sys.exit(1)
    final_dir, prd1_dir, report = sys.argv[1:4]
    fin, prd = load(final_dir), load(prd1_dir)
    rows = [r for r in csv.reader(open(report)) if len(r) >= 4 and r[3].strip() == 'ADDED']
    cnt, skipped, hits = {}, 0, []
    for r in rows:
        own = FOL.get(r[0].split('/')[0])
        if not own:
            continue
        where = fin.get(r[2], [])
        # service reverted / no longer in its own folder -> not part of the PR any more
        if not any(w[0] == own for w in where):
            skipped += 1
            continue
        cnt[own] = cnt.get(own, 0) + 1
        for w in where:
            if w[0] != own:
                hits.append((own, r[0], r[1], r[2], w[0], w[1],
                             ';'.join(sorted(set(p[0] for p in prd.get(r[2], []))))))
    print('checked (still in PR):', cnt, ' | skipped (reverted):', skipped)
    print('FOUND IN ANOTHER FOLDER:', len(hits))
    for h in hits:
        print('%s %s | also in UAT %s (%s) | PRD1 has it in: %s' % (h[0], h[3], h[4], h[5], h[6] or 'NONE'))
    with open('overlaps.csv', 'w', newline='') as fh:
        w = csv.writer(fh)
        w.writerow(['own', 'added_file', 'product', 'service', 'other', 'other_file', 'prd1_folders'])
        w.writerows(hits)
    print('written: overlaps.csv')


if __name__ == '__main__':
    main()

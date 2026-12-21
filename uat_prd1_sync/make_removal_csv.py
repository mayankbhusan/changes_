#!/usr/bin/env python3
"""
make_removal_csv.py - turn overlaps.csv into the list that remove_services.py reads.

Pick WHICH side to remove from: for every overlap row where the service was added
in <own> and also exists in <other>, the service is removed from <other>.

Usage:
    python3 make_removal_csv.py <final_dir> overlaps.csv <own> <other> <out.csv>

Example (we added to DAILY, remove the copy from MONTHLY):
    python3 make_removal_csv.py repo_final overlaps.csv DAILY MONTHLY dup_daily_vs_monthly.csv
    python3 remove_services.py repo_final dup_daily_vs_monthly.csv out_daily_vs_monthly_rm

The output file has the same columns as dup_kedw_vs_monthly.csv:
    kedw_file,product,service,also_in_monthly_file   (the last column is the file the service is removed FROM)
Nothing is changed in <final_dir>; this only writes <out.csv>.
"""
import csv, glob, json, os, sys

FOLDER = {'DAILY': 'dag_config', 'MONTHLY': 'dag_config_monthly',
          'USLRR': 'dag_config_USLRR', 'KEDW': 'dag_config_kedw'}


def main():
    if len(sys.argv) != 6:
        print(__doc__)
        sys.exit(1)
    final_dir, overlaps, own, other, out = sys.argv[1:6]
    if own not in FOLDER or other not in FOLDER:
        sys.exit('own/other must be one of: ' + ', '.join(FOLDER))
    n = 0
    with open(out, 'w', newline='') as fh:
        w = csv.writer(fh)
        w.writerow(['kedw_file', 'product', 'service', 'also_in_monthly_file'])  # names remove_services.py reads
        for r in csv.DictReader(open(overlaps)):
            if r['own'] != own or r['other'] != other:
                continue
            rel = '%s/product/%s' % (FOLDER[other], r['other_file'])
            path = os.path.join(final_dir, rel)
            prod = None
            for p, svcs in json.load(open(path)).items():
                if r['service'] in svcs:
                    prod = p
                    break
            if prod is None:
                print('SKIP (not found in %s): %s' % (rel, r['service']))
                continue
            w.writerow([r['added_file'], prod, r['service'], rel])
            print('%s  (product %s)  remove from %s' % (r['service'], prod, rel))
            n += 1
    print('%d rows written to %s' % (n, out))


if __name__ == '__main__':
    main()

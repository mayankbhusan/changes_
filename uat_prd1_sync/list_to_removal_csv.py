#!/usr/bin/env python3
"""
list_to_removal_csv.py - build the removal list for remove_services.py from service names.

Usage:
    python3 list_to_removal_csv.py <final_dir> <FOLDER> <out.csv> SERVICE [SERVICE ...]
FOLDER is DAILY, MONTHLY, USLRR or KEDW. Each service is looked up in that folder's
files of <final_dir>; the output has the columns remove_services.py reads.

Example (take the 3 TSYS services back out of DAILY):
    python3 list_to_removal_csv.py repo_final DAILY tsys_rm.csv ACCT-TSYS-CACCOUNTS ACCT-TSYS-CARDX ACCT-TSYS-CINSTALMENTS
    python3 remove_services.py repo_final tsys_rm.csv out_tsys_rm
"""
import csv, glob, json, os, sys

FOLDER = {'DAILY': 'dag_config', 'MONTHLY': 'dag_config_monthly',
          'USLRR': 'dag_config_USLRR', 'KEDW': 'dag_config_kedw'}


def main():
    if len(sys.argv) < 5 or sys.argv[2] not in FOLDER:
        print(__doc__)
        sys.exit(1)
    final_dir, folder, out = sys.argv[1:4]
    names = sys.argv[4:]
    found = {}
    for f in sorted(glob.glob('%s/%s/product/*_dependency_config.json' % (final_dir, FOLDER[folder]))):
        for prod, svcs in json.load(open(f)).items():
            for s in svcs:
                if s in names:
                    found.setdefault(s, []).append((prod, os.path.basename(f)))
    n = 0
    with open(out, 'w', newline='') as fh:
        w = csv.writer(fh)
        w.writerow(['kedw_file', 'product', 'service', 'also_in_monthly_file'])  # names remove_services.py reads
        for s in names:
            hits = found.get(s, [])
            if len(hits) != 1:
                print('PROBLEM: %s found %d times in %s (need exactly 1) - not written' % (s, len(hits), folder))
                continue
            prod, fn = hits[0]
            rel = '%s/product/%s' % (FOLDER[folder], fn)
            w.writerow([rel, prod, s, rel])
            print('%s  (product %s)  remove from %s' % (s, prod, rel))
            n += 1
    print('%d of %d rows written to %s' % (n, len(names), out))


if __name__ == '__main__':
    main()

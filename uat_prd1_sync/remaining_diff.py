#!/usr/bin/env python3
"""
remaining_diff.py - READ-ONLY summary of what is still different, from dag_diff.py output.
It writes no files (so nothing of yours gets overwritten).

Usage:
    python3 dag_diff.py <uat_dir> <prd1_dir> > check_new.csv
    python3 remaining_diff.py check_new.csv
Shows: status counts, and for CHANGED rows how many are
  - dependencies where PRD1 has tables UAT lacks   (these still need adding)
  - dependencies where only UAT has extra tables   (ignored by our rule)
  - partition_details differences                  (Zilesh decides)
  - other fields (e.g. run_on_days)                (Zilesh decides)
plus the files holding the 'still needs adding' rows.
"""
import collections, csv, sys


def tables(s):
    s = s.strip().strip('"')
    return set(t.strip() for t in s.split(',') if t.strip())


def main():
    if len(sys.argv) != 2:
        print(__doc__)
        sys.exit(1)
    status = collections.Counter()
    need, uat_extra, part, other = collections.Counter(), 0, collections.Counter(), collections.Counter()
    for r in csv.DictReader(open(sys.argv[1], encoding='utf-8', newline='')):
        status[r['status']] += 1
        if r['status'] != 'CHANGED':
            continue
        field = r['path'].split(' > ')[-1]
        if field == 'dependencies':
            if tables(r['prd1_value']) - tables(r['uat_value']):
                need[r['file']] += 1
            else:
                uat_extra += 1
        elif field == 'partition_details':
            part[r['file']] += 1
        else:
            other[r['file']] += 1
    print('status counts:', dict(status))
    print('dependencies: PRD1 has tables UAT lacks (still to add):', sum(need.values()))
    print('dependencies: only UAT has extra tables (ignored)      :', uat_extra)
    print('partition_details differences (Zilesh decides)         :', sum(part.values()))
    print('other field differences (Zilesh decides)               :', sum(other.values()))
    for title, c in (('STILL TO ADD', need), ('PARTITION', part), ('OTHER', other)):
        for f, n in c.most_common():
            print('%-12s %4d  %s' % (title, n, f))


if __name__ == '__main__':
    main()

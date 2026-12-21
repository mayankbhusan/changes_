#!/usr/bin/env python3
"""
remaining_real.py - READ-ONLY. Splits the 'PRD1 has tables UAT lacks' rows of a dag_diff.py
output into
  RENAME-ONLY : the PRD1 tables are only differently NAMED versions of tables UAT already has
                (EBBS_DF_XX_EBBS_ vs EBBS_XX_EBBS_, RLS_, HOGAN_, CLASS_ASL_CATEG ... same rules as
                classify_extra) -> naming question for Zilesh, nothing is missing
  REAL        : tables that exist only in PRD1 -> these still have to be added (or held)
Writes no files.

Usage:
    python3 remaining_real.py check_r2.csv
"""
import collections, csv, json, re, sys

EB = re.compile(r'^EBBS_(?:DF_)?([A-Z]{2})_EBBS_(?:\1_)?(.+)$')
RL = re.compile(r'^RLS_(?:DF_)?([A-Z]{2})_RLS_(?:\1_)?(.+)$')
HG = re.compile(r'^HOGAN_[A-Z]{2}_HOG_[A-Z]{2}_(.+)$')


def canon(t):
    m = EB.match(t)
    if m:
        return ('EBBS', m.group(1), m.group(2))
    m = RL.match(t)
    if m:
        return ('RLS', m.group(1), m.group(2))
    m = HG.match(t)
    if m:
        return ('HOGAN', m.group(1))
    if t == 'HOG_PROD_CODE':
        return ('HOGAN', 'PROD_CODE')
    if 'CLASS_ASL_CATEG' in t:
        return 'CLASS_ASL_CATEG'
    t = t.replace('_S4_PSFN3', '_PSGL_PSFN3')
    if t == 'COMPANY_CODE':
        t = 'MDG_ALL_SLT_COMPANY_CODE'
    return t


def val(x):
    try:
        v = json.loads(x)
    except ValueError:
        v = x
    return v if isinstance(v, str) else json.dumps(v, sort_keys=True)


def tables(s):
    return [t.strip() for t in s.split(',') if t.strip()]


def main():
    if len(sys.argv) != 2:
        print(__doc__)
        sys.exit(1)
    rename_rows = rename_tabs = 0
    real = []
    per_file = collections.Counter()
    for r in csv.DictReader(open(sys.argv[1], encoding='utf-8', newline='')):
        if r['status'] != 'CHANGED' or not r['path'].endswith('dependencies'):
            continue
        u, p = tables(val(r['uat_value'])), tables(val(r['prd1_value']))
        extra = [t for t in p if t not in set(u)]
        if not extra:
            continue
        uc = set(canon(t) for t in u if t not in set(p))
        uc |= set(canon(t) for t in u)
        really = [t for t in extra if canon(t) not in uc]
        svc = ' > '.join(r['path'].split(' > ')[:-1])
        if really:
            real.append((r['file'], svc, ','.join(really)))
        else:
            rename_rows += 1
            rename_tabs += len(extra)
            per_file[r['file']] += 1
    print('RENAME-ONLY rows (nothing missing, naming differs): %d rows / %d tables' % (rename_rows, rename_tabs))
    print('REAL PRD1-only tables still missing in UAT        : %d rows' % len(real))
    for f, s, t in real:
        print('REAL  %s | %s | %s' % (f, s, t))
    print('--- rename-only rows per file')
    for f, n in per_file.most_common():
        print('%4d  %s' % (n, f))


if __name__ == '__main__':
    main()

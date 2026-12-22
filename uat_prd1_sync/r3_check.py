#!/usr/bin/env python3
"""
r3_check.py - READ-ONLY. Answers Zilesh's 22 Dec points on a UAT tree:
  1. KEDW services that are also in MONTHLY            -> list to remove from MONTHLY
  1b. USLRR services that are also in DAILY             -> list to remove from DAILY
  4. DAILY sub_ldgr: services that were removed vs the original repo copy - are they in USLRR / any other dag?
  3. (optional) find a service in UAT and PRD1 and say how to add it to USLRR

Usage:
    python3 r3_check.py <uat_tree> <prd1_tree> <base_tree> <out_dir> [SERVICE_NAME ...]
Example:
    python3 r3_check.py repo_r3 airflow_home_prd1 repo_dags r3_report PRTY_RTNG-EBBS-MASTCRG_DE

<out_dir> must not exist (or be empty). Files written there:
    rm_monthly.csv   services to remove from MONTHLY (also in KEDW, PRD1 does not keep them in MONTHLY)
    rm_daily.csv     services to remove from DAILY   (also in USLRR, PRD1 does not keep them in DAILY)
    hold_*.csv       overlaps where PRD1 itself has the service in the folder we would remove from -> Zilesh decides
    sub_ldgr_removed.csv   every service missing from DAILY sub_ldgr vs <base_tree>, and where it lives now
    add_<service>.txt      (only when a service is given and PRD1 has it in USLRR) input for add_services.py
rm_*.csv have the columns remove_services.py reads (kedw_file,product,service,also_in_monthly_file;
the last column is the file the service is removed FROM).
"""
import csv, glob, json, os, re, sys

FOL = {'dag_config': 'DAILY', 'dag_config_monthly': 'MONTHLY',
       'dag_config_USLRR': 'USLRR', 'dag_config_kedw': 'KEDW'}
HEAD = ['kedw_file', 'product', 'service', 'also_in_monthly_file', 'prd1_folders']
SUB = 'dag_config/product/sub_ldgr_dependency_config.json'


def jfile(p):
    return json.loads(open(p, 'rb').read().decode('utf-8').lstrip('\ufeff'))


def load(base):
    """service -> [(FOLDER_NAME, relpath, product, value_dict)]"""
    d = {}
    for fol, nm in FOL.items():
        for f in sorted(glob.glob('%s/%s/product/*_dependency_config.json' % (base, fol))):
            rel = '%s/product/%s' % (fol, os.path.basename(f))
            for prod, svcs in jfile(f).items():
                for s, v in svcs.items():
                    d.setdefault(s, []).append((nm, rel, prod, v))
    return d


def folders(occ):
    return sorted(set(o[0] for o in occ))


def where(occ):
    return ';'.join('%s:%s' % (o[0], os.path.basename(o[1]).replace('_dependency_config.json', '')) for o in occ) or 'NONE'


def overlap(uat, prd1, keep, drop, out_rm, out_hold):
    rm, hold = [], []
    for s, occ in sorted(uat.items()):
        ks = [o for o in occ if o[0] == keep]
        ds = [o for o in occ if o[0] == drop]
        if not ks or not ds:
            continue
        pf = set(o[0] for o in prd1.get(s, []))
        for dd in ds:
            row = [ks[0][1], dd[2], s, dd[1], ';'.join(sorted(pf)) or 'NONE']
            (hold if drop in pf else rm).append(row)
    for name, rows in ((out_rm, rm), (out_hold, hold)):
        with open(name, 'w', newline='') as fh:
            w = csv.writer(fh)
            w.writerow(HEAD)
            w.writerows(rows)
    per = {}
    for r in rm:
        per[r[3]] = per.get(r[3], 0) + 1
    print('%s also in %s: %d  -> remove from %s: %d | PRD1 itself keeps it in %s (HOLD for Zilesh): %d'
          % (keep, drop, len(rm) + len(hold), drop, len(rm), drop, len(hold)))
    for f, n in sorted(per.items()):
        print('      %4d  %s' % (n, f))


def sub_ldgr(uat, prd1, base, tree, out):
    bp, cp = os.path.join(base, SUB), os.path.join(tree, SUB)
    if not (os.path.exists(bp) and os.path.exists(cp)):
        print('sub_ldgr: file missing in base or tree - skipped')
        return
    b, c = jfile(bp), jfile(cp)
    now = set(s for svcs in c.values() for s in svcs)
    rows, n_us, n_other, n_none, n_prd_daily = [], 0, 0, 0, 0
    for prod, svcs in b.items():
        for s in svcs:
            if s in now:
                continue
            occ = uat.get(s, [])
            po = prd1.get(s, [])
            us = [o for o in occ if o[0] == 'USLRR']
            if us:
                n_us += 1
            elif occ:
                n_other += 1
            else:
                n_none += 1
            if any(o[1] == SUB for o in po):
                n_prd_daily += 1
            rows.append([prod, s, where(occ), where(po)])
    with open(os.path.join(out, 'sub_ldgr_removed.csv'), 'w', newline='') as fh:
        w = csv.writer(fh)
        w.writerow(['product', 'service', 'UAT_now_in', 'PRD1_in'])
        w.writerows(rows)
    print('DAILY sub_ldgr: %d service(s) removed vs original repo copy' % len(rows))
    print('      now in UAT USLRR            : %d' % n_us)
    print('      now in another UAT dag only : %d' % n_other)
    print('      NOT ANYWHERE in UAT         : %d   <- must be 0 (if not, tell me)' % n_none)
    print('      PRD1 still has it in DAILY sub_ldgr: %d' % n_prd_daily)


def find(name, uat, prd1, tree, out):
    keys = [name] if (name in uat or name in prd1) else sorted(k for k in set(uat) | set(prd1) if name in k)
    if not keys:
        print('\n== %s : NOT FOUND in UAT or PRD1' % name)
        return
    for key in keys:
        print('\n== service %s' % key)
        for label, d in (('UAT', uat), ('PRD1', prd1)):
            if key not in d:
                print('  %-4s : not present' % label)
            for nm, rel, prod, v in d.get(key, []):
                print('  %-4s %-8s %s | product %s' % (label, nm, rel, prod))
                print('         dependencies     : %s' % v.get('dependencies'))
                print('         partition_details: %s' % v.get('partition_details'))
        ua = [o for o in uat.get(key, []) if o[0] == 'USLRR']
        pu = [o for o in prd1.get(key, []) if o[0] == 'USLRR']
        if ua:
            print('  ACTION: NONE - already in UAT USLRR (%s)' % ua[0][1])
        elif pu:
            rel, prod = pu[0][1], pu[0][2]
            if os.path.exists(os.path.join(tree, rel)):
                lst = os.path.join(out, 'add_%s.txt' % re.sub(r'[^A-Za-z0-9_.-]', '_', key))
                open(lst, 'w').write('%s\n%s > %s\n' % (rel, prod, key))
                print('  ACTION: ADD - PRD1 has it in USLRR and the UAT file exists. Input written: %s' % lst)
            else:
                print('  ACTION: COPY FILE - PRD1 has it in USLRR but UAT has NO file %s' % rel)
        else:
            print('  ACTION: STOP - PRD1 does NOT have it in USLRR. Send me this screen.')
        others = [o for o in uat.get(key, []) if o[0] != 'USLRR']
        if others:
            print('  NOTE: UAT also has it in %s - after adding it to USLRR, re-run this check '
                  'to remove it from there.' % where(others))


def main():
    if len(sys.argv) < 5:
        print(__doc__)
        sys.exit(1)
    tree, prd1_tree, base, out = sys.argv[1:5]
    names = sys.argv[5:]
    for d in (tree, prd1_tree, base):
        if not os.path.isdir(d):
            sys.exit('not a folder: ' + d)
    if os.path.exists(out) and os.listdir(out):
        sys.exit('%s already exists and is not empty - choose a new name' % out)
    os.makedirs(out, exist_ok=True)
    uat, prd1 = load(tree), load(prd1_tree)
    print('--- 1. KEDW vs MONTHLY')
    overlap(uat, prd1, 'KEDW', 'MONTHLY', os.path.join(out, 'rm_monthly.csv'), os.path.join(out, 'hold_kedw_monthly.csv'))
    print('--- 1b. USLRR vs DAILY')
    overlap(uat, prd1, 'USLRR', 'DAILY', os.path.join(out, 'rm_daily.csv'), os.path.join(out, 'hold_uslrr_daily.csv'))
    print('--- 4. DAILY sub_ldgr removed services')
    sub_ldgr(uat, prd1, base, tree, out)
    for n in names:
        print('--- 3. find %s' % n)
        find(n, uat, prd1, tree, out)
    print('\nwritten to', out)


if __name__ == '__main__':
    main()

#!/usr/bin/env python3
"""
apply_renames.py - copy the PRD1 table NAMES into UAT for every row of the rename files
(2a_rename_KEEP_PRD1.csv and 2b_rename_needs_decision.csv from zilesh_report.py).
Zilesh (22 Dec): "we can copy the values from files 2a and 2b which are present in PRD1 directly to UAT".

For each row (file, service, UAT_table, PRD1_table) the UAT table inside that service's "dependencies"
line is replaced by the PRD1 table (same position). Nothing else in the file is touched (text-level edit).
A service that is no longer in the file (e.g. removed as an overlap) is skipped and listed.

Usage:
    python3 apply_renames.py <tree> <2a.csv> <2b.csv> <out_dir>
Example:
    python3 apply_renames.py repo_r3b zilesh_report2/2a_rename_KEEP_PRD1.csv zilesh_report2/2b_rename_needs_decision.csv out_r3_ren
Only the changed files are written to <out_dir> (must not exist). Every file is checked: valid JSON, equal to the
expected result, and only "dependencies" lines changed. Any CHECK line = nothing is written for that file.
"""
import collections, copy, csv, difflib, json, os, re, sys

STR = re.compile(r'"(?:[^"\\]|\\.)*"')
DEP = re.compile(r'^(\s*"dependencies"\s*:\s*")([^"\\]*)("\s*,?\s*)$')


def delta(l):
    t = STR.sub('""', l)
    return t.count('{') - t.count('}')


def jload(t):
    return json.loads(t.lstrip('\ufeff'))


def product_span(lines, product):
    pre = re.compile(r'^\s*"%s"\s*:\s*\{\s*$' % re.escape(product))
    ps = [i for i, l in enumerate(lines) if pre.match(l)]
    if len(ps) != 1:
        return None
    pi = ps[0]
    d, da = 0, []
    for i in range(pi, len(lines)):
        d += delta(lines[i])
        da.append(d)
        if d == 0:
            return pi, i, da
    return None


def locate(lines, product, svc):
    sp = product_span(lines, product)
    if not sp:
        return None, 'product line not found exactly once'
    pi, pe, da = sp
    sre = re.compile(r'^\s*"%s"\s*:\s*\{' % re.escape(svc))
    hits = [i for i in range(pi + 1, pe) if sre.match(lines[i]) and da[i - pi - 1] == 1]
    if len(hits) != 1:
        return None, 'service line found %d times' % len(hits)
    i = hits[0]
    j = next((k for k in range(i, pe) if da[k - pi] == 1), None)
    return ((i, j), None) if j is not None else (None, 'service end not found')


def main():
    if len(sys.argv) != 5:
        print(__doc__)
        sys.exit(1)
    tree, f2a, f2b, out = sys.argv[1:5]
    if os.path.exists(out) and os.listdir(out):
        sys.exit('%s already exists and is not empty - choose a new name' % out)
    plan = collections.OrderedDict()   # file -> (prod, svc) -> {uat: [prd1,...]}
    nrows = 0
    for cf in (f2a, f2b):
        for r in csv.DictReader(open(cf, encoding='utf-8-sig', newline='')):
            if r['UAT_table'].startswith('('):
                continue
            prod, svc = [x.strip() for x in r['service'].split(' > ', 1)]
            m = plan.setdefault(r['file'], collections.OrderedDict()).setdefault((prod, svc), collections.OrderedDict())
            lst = m.setdefault(r['UAT_table'], [])
            if r['PRD1_table'] not in lst:
                lst.append(r['PRD1_table'])
            nrows += 1
    print('rename rows read: %d | files: %d' % (nrows, len(plan)))
    bad = changed_files = n_services = n_tables = 0
    skipped = []
    for rel, svcs in plan.items():
        p = os.path.join(tree, rel)
        if not os.path.exists(p):
            print('CHECK  %-62s file missing in tree' % rel)
            bad += 1
            continue
        txt = open(p, 'rb').read().decode('utf-8')
        crlf = '\r\n' in txt
        if crlf and txt.count('\n') != txt.count('\r\n'):
            print('CHECK  %-62s mixed line endings' % rel)
            bad += 1
            continue
        eol = '\r\n' if crlf else '\n'
        lines = txt.replace('\r\n', '\n').split('\n')
        j0 = jload(txt)
        exp = copy.deepcopy(j0)
        err = None
        fs = ft = 0
        for (prod, svc), mp in svcs.items():
            if svc not in j0.get(prod, {}):
                skipped.append((rel, prod, svc, 'service not in file'))
                continue
            loc, e = locate(lines, prod, svc)
            if e:
                err = '%s: %s' % (svc, e)
                break
            i, j = loc
            idx = [k for k in range(i, j + 1) if DEP.match(lines[k])]
            if len(idx) != 1:
                err = '%s: dependencies line found %d times' % (svc, len(idx))
                break
            m = DEP.match(lines[idx[0]])
            val = m.group(2)
            if val != j0[prod][svc].get('dependencies'):
                err = '%s: line text differs from JSON value' % svc
                break
            tokens = val.split(',')
            if any(t != t.strip() or not t for t in tokens):
                err = '%s: spaces or empty items in dependencies' % svc
                break
            existing, inserted, new = set(tokens), set(), []
            for u in mp:
                if u not in existing and not all(x in existing for x in mp[u]):
                    err = '%s: UAT table %s not in the line' % (svc, u)
                    break
            if err:
                break
            for t in tokens:
                if t in mp:
                    ft += 1
                    for x in mp[t]:
                        if x in existing or x in inserted:
                            continue
                        new.append(x)
                        inserted.add(x)
                else:
                    new.append(t)
            if new == tokens:
                continue
            nv = ','.join(new)
            lines[idx[0]] = m.group(1) + nv + m.group(3)
            exp[prod][svc]['dependencies'] = nv
            fs += 1
        if err:
            print('CHECK  %-62s %s' % (rel, err))
            bad += 1
            continue
        if not fs:
            print('SKIP   %-62s nothing to change' % rel)
            continue
        new_txt = eol.join(lines)
        try:
            nj = jload(new_txt)
        except Exception as e:
            print('CHECK  %-62s invalid JSON: %s' % (rel, e))
            bad += 1
            continue
        a = txt.replace('\r\n', '\n').split('\n')
        b = new_txt.replace('\r\n', '\n').split('\n')
        d = [x for x in difflib.ndiff(a, b) if x[:2] in ('+ ', '- ')]
        rem = [x for x in d if x[0] == '-']
        add = [x for x in d if x[0] == '+']
        ok = (json.dumps(nj) == json.dumps(exp) and len(rem) == len(add) == fs
              and all('"dependencies"' in x for x in d) and all(x[2:] == x[2:].rstrip() for x in add))
        print('%-6s %-62s %d service(s), %d table(s) renamed, json_equal=%s -%d +%d'
              % ('OK' if ok else 'CHECK', rel, fs, ft, json.dumps(nj) == json.dumps(exp), len(rem), len(add)))
        if not ok:
            bad += 1
            continue
        op = os.path.join(out, rel)
        os.makedirs(os.path.dirname(op), exist_ok=True)
        open(op, 'wb').write(new_txt.encode('utf-8'))
        changed_files += 1
        n_services += fs
        n_tables += ft
    if skipped:
        with open('renames_skipped.csv', 'w', newline='') as fh:
            w = csv.writer(fh)
            w.writerow(['file', 'product', 'service', 'reason'])
            w.writerows(skipped)
    print('\nFILES CHANGED: %d | services: %d | tables renamed: %d | services skipped (not in file): %d%s'
          % (changed_files, n_services, n_tables, len(skipped), ' (see renames_skipped.csv)' if skipped else ''))
    print('FILES NEEDING CHECK:', bad)


if __name__ == '__main__':
    main()

#!/usr/bin/env python3
"""
zilesh_report.py - READ-ONLY on your data. Builds one Excel-readable CSV per DECISION for Zilesh from a
dag_diff.py output (check_r2.csv), so every single difference can be shown with the UAT value next to the
PRD1 value.

Usage:
    python3 zilesh_report.py check_r2.csv <out_dir>        (<out_dir> must not exist yet or be empty)

Files written to <out_dir>:
  1_held_PRD1_tables.csv     PRD1 has tables that UAT does not have in ANY form (the held rows / PRD1 mistakes)
  2a_rename_KEEP_PRD1.csv    renamed tables whose PRD1 name has DF or EGLEX -> decided: use the PRD1 name (no question)
  2b_rename_needs_decision.csv  the other renamed tables: UAT table <-> PRD1 table (Zilesh to decide)
  3_partition_details.csv    partition_details differences, UAT vs PRD1 (+ note if a GB service has country MY)
  4_other_fields.csv         other fields (e.g. run_on_days), UAT vs PRD1
  0_summary.txt              the counts
Open the CSV files in Excel (UTF-8 with BOM, so Excel shows them correctly).
"""
import collections, csv, json, os, re, sys

EB = re.compile(r'^EBBS_(?:DF_)?([A-Z]{2})_EBBS_(?:\1_)?(.+)$')
RL = re.compile(r'^RLS_(?:DF_)?([A-Z]{2})_RLS_(?:\1_)?(.+)$')
HG = re.compile(r'^HOGAN_[A-Z]{2}_HOG_[A-Z]{2}_(.+)$')


def canon(t):  # same rules as remaining_real.py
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


def keep_prd1(t):
    # rule from Mayank (21 Dec): if the PRD1 table name contains the word DF or EGLEX, keep the PRD1 name
    return bool({'DF', 'EGLEX'} & set(re.split(r'[^A-Za-z0-9]+', t.upper())))


def val(x):
    try:
        v = json.loads(x)
    except ValueError:
        v = x
    return v if isinstance(v, str) else json.dumps(v, sort_keys=True)


def tables(s):
    return [t.strip() for t in s.split(',') if t.strip()]


def writer(path, header):
    f = open(path, 'w', encoding='utf-8-sig', newline='')
    w = csv.writer(f)
    w.writerow(header)
    return f, w


def main():
    if len(sys.argv) != 3:
        print(__doc__)
        sys.exit(1)
    src, out = sys.argv[1], sys.argv[2]
    if os.path.exists(out) and os.listdir(out):
        sys.exit('%s already exists and is not empty - choose a new name' % out)
    os.makedirs(out, exist_ok=True)
    f1, w1 = writer(os.path.join(out, '1_held_PRD1_tables.csv'),
                    ['file', 'service', 'tables_only_in_PRD1', 'UAT_dependencies', 'PRD1_dependencies'])
    f2, w2 = writer(os.path.join(out, '2b_rename_needs_decision.csv'),
                    ['file', 'service', 'UAT_table', 'PRD1_table'])
    f2a, w2a = writer(os.path.join(out, '2a_rename_KEEP_PRD1.csv'),
                      ['file', 'service', 'UAT_table', 'PRD1_table'])
    n2a = 0
    f3, w3 = writer(os.path.join(out, '3_partition_details.csv'),
                    ['file', 'service', 'UAT_value', 'PRD1_value', 'note'])
    f4, w4 = writer(os.path.join(out, '4_other_fields.csv'),
                    ['file', 'service', 'field', 'UAT_value', 'PRD1_value'])
    n1 = n3 = n4 = 0
    n2_rows = n2_pairs = 0
    unpaired = 0
    per2 = collections.Counter()
    for r in csv.DictReader(open(src, encoding='utf-8', newline='')):
        if r['status'] != 'CHANGED':
            continue
        parts = r['path'].split(' > ')
        field, svc = parts[-1], ' > '.join(parts[:-1])
        uv, pv = val(r['uat_value']), val(r['prd1_value'])
        if field == 'dependencies':
            u, p = tables(uv), tables(pv)
            extra = [t for t in p if t not in set(u)]
            if not extra:
                continue
            ucan = collections.defaultdict(list)
            for t in u:
                if t not in set(p):
                    ucan[canon(t)].append(t)
            allcan = set(canon(t) for t in u)
            real = [t for t in extra if canon(t) not in allcan]
            ren = [t for t in extra if canon(t) in allcan]
            if real:
                w1.writerow([r['file'], svc, ','.join(real), uv, pv])
                n1 += 1
            if ren:
                n2_rows += 1
                per2[r['file']] += 1
                for t in ren:
                    mates = ucan.get(canon(t), [])
                    if mates:
                        for m in mates:
                            if keep_prd1(t):
                                w2a.writerow([r['file'], svc, m, t])
                                n2a += 1
                            else:
                                w2.writerow([r['file'], svc, m, t])
                        n2_pairs += 1
                    else:  # UAT already has this table under the PRD1 name
                        w2.writerow([r['file'], svc, '(UAT has an equivalent already)', t])
                        unpaired += 1
        elif field == 'partition_details':
            note = ''
            if re.search(r'_GB\b', svc) and 'country_val=MY' in uv:
                note = 'UAT: GB service but country_val=MY (looks like a UAT mistake)'
            elif re.search(r'_MY\b', svc) and 'country_val=GB' in uv:
                note = 'UAT: MY service but country_val=GB (looks like a UAT mistake)'
            w3.writerow([r['file'], svc, uv, pv, note])
            n3 += 1
        else:
            w4.writerow([r['file'], svc, field, uv, pv])
            n4 += 1
    for f in (f1, f2, f2a, f3, f4):
        f.close()
    lines = [
        '1_held_PRD1_tables.csv   : %d rows  (PRD1 tables UAT does not have in any form)' % n1,
        '2a_rename_KEEP_PRD1.csv  : %d table pairs (PRD1 name has DF or EGLEX -> keep PRD1 name, decided)' % n2a,
        '2b_rename_needs_decision : same renames minus 2a; %d service rows / %d table pairs in total, %d already under PRD1 name'
        % (n2_rows, n2_pairs, unpaired),
        '3_partition_details.csv  : %d rows' % n3,
        '4_other_fields.csv       : %d rows' % n4,
        '--- rename-only service rows per file',
    ] + ['%4d  %s' % (n, f) for f, n in per2.most_common()]
    open(os.path.join(out, '0_summary.txt'), 'w').write('\n'.join(lines) + '\n')
    print('\n'.join(lines))
    print('written to', out)


if __name__ == '__main__':
    main()

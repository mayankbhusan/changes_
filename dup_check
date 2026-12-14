import csv, glob, json, os, sys, collections

base = sys.argv[1] if len(sys.argv) > 1 else 'repo_plus'
rep = sys.argv[2] if len(sys.argv) > 2 else 'added_services_report.csv'

def services(folder):
    """service key -> list of (file, product) for every json directly under <folder>/product/"""
    d = collections.defaultdict(list)
    for p in sorted(glob.glob(os.path.join(base, folder, 'product', '*.json'))):
        try:
            j = json.load(open(p, encoding='utf-8-sig'))
        except Exception as e:
            print('CANNOT READ', p, e); continue
        for prod, svcs in j.items():
            for s in svcs:
                d[s].append((os.path.relpath(p, base), prod))
    return d

added = [r for r in csv.DictReader(open(rep)) if r['status'] == 'ADDED']
uslrr, monthly = services('dag_config_USLRR'), services('dag_config_monthly')

out1, out2 = [], []
for r in added:
    folder = r['file'].split('/')[0]
    if folder == 'dag_config' and r['service'] in uslrr:
        for f, p in uslrr[r['service']]:
            out1.append([r['file'], r['product'], r['service'], f])
    if folder == 'dag_config_kedw' and r['service'] in monthly:
        for f, p in monthly[r['service']]:
            out2.append([r['file'], r['product'], r['service'], f])

for name, hdr, rows in (('dup_daily_vs_uslrr.csv', ['daily_file', 'product', 'service', 'also_in_uslrr_file'], out1),
                        ('dup_kedw_vs_monthly.csv', ['kedw_file', 'product', 'service', 'also_in_monthly_file'], out2)):
    with open(name, 'w', newline='') as f:
        w = csv.writer(f); w.writerow(hdr); w.writerows(rows)

n = collections.Counter(r['file'].split('/')[0] for r in added)
print('newly added services read from report:', dict(n))
print('\n1) daily services (newly added) that also exist in USLRR : %d  -> dup_daily_vs_uslrr.csv' % len(out1))
for r in out1: print('   %-45s %s' % (r[2], r[3].split('/')[-1]))
print('\n2) KEDW services (newly added) that also exist in monthly : %d  -> dup_kedw_vs_monthly.csv' % len(out2))
for r in out2: print('   %-45s %s' % (r[2], r[3].split('/')[-1]))

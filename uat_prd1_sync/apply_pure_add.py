import csv, json, os, re, sys

if len(sys.argv) != 4:
    sys.exit('usage: apply_pure_add.py <base_dir> <pure_add.csv> <out_dir>')
base, csv_path, out_dir = sys.argv[1:]

def no_dup(pairs):
    d = {}
    for k, v in pairs:
        if k in d:
            raise ValueError('duplicate key ' + k)
        d[k] = v
    return d

by_file = {}
for r in csv.DictReader(open(csv_path, newline='')):
    by_file.setdefault(r['file'], []).append(r)

total = 0
for rel, rows in sorted(by_file.items()):
    src = os.path.join(base, rel)
    if not os.path.exists(src):
        print('MISSING in base, skipped:', rel); continue
    with open(src, encoding='utf-8', newline='') as h:   # keeps CRLF/LF exactly
        text = h.read()
    try:
        data = json.loads(text, object_pairs_hook=no_dup)
    except ValueError as e:
        print('SKIPPED (bad file)', rel, e); continue
    new_text, n, svcs = text, 0, 0
    for r in rows:
        prod, svc = [x.strip() for x in r['service'].split(' > ', 1)]
        node = data.get(prod, {}).get(svc)
        if not isinstance(node, dict) or 'dependencies' not in node:
            print('  NOT FOUND, skipped:', rel, r['service']); continue
        old = node['dependencies']
        have = [t for t in old.split(',') if t]
        new = [t for t in r['tables_only_in_prd1'].split(',') if t and t not in have]
        if not new:
            continue
        key = re.compile(r'"' + re.escape(svc) + r'"\s*:\s*\{')
        ms = list(key.finditer(new_text))
        if len(ms) != 1:
            print('  SKIPPED (service key found %d times):' % len(ms), rel, svc); continue
        dep = re.compile(r'("dependencies"\s*:\s*")((?:[^"\\]|\\.)*)(")')
        m = dep.search(new_text, ms[0].end())
        if not m or m.group(2) != old:
            print('  SKIPPED (could not match text):', rel, svc); continue
        new_text = new_text[:m.start(2)] + ','.join(have + new) + new_text[m.end(2):]
        n += len(new); svcs += 1
    if n:
        json.loads(new_text)                       # must still be valid JSON
        out = os.path.join(out_dir, rel)
        os.makedirs(os.path.dirname(out), exist_ok=True)
        with open(out, 'w', encoding='utf-8', newline='') as h:
            h.write(new_text)
        a, b = text.splitlines(), new_text.splitlines()
        diff = sum(1 for x, y in zip(a, b) if x != y) if len(a) == len(b) else -1
        flag = 'OK' if diff == svcs else 'CHECK (changed lines=%d)' % diff
        print(rel, '+%d tables in %d services  %s' % (n, svcs, flag))
        total += n
print('TOTAL TABLES ADDED:', total)

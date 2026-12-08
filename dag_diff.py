import csv, json, os, re, sys

def norm(x):
    return re.sub(r'(?i)prd1|uat', 'ENV', x)

def clean(v):
    if isinstance(v, dict):
        return {norm(k): clean(x) for k, x in v.items()}
    if isinstance(v, list):
        return [clean(x) for x in v]
    return norm(v) if isinstance(v, str) else v

def load(root):
    if not os.path.isdir(root):
        sys.exit('Folder not found: ' + root)
    out = {}
    for d, dirs, files in os.walk(root):
        dirs[:] = [x for x in dirs if 'backup' not in x.lower()]
        for f in files:
            if f.endswith('.json'):
                p = os.path.join(d, f)
                rel = os.path.relpath(p, root)
                try:
                    with open(p) as h:
                        out[rel] = clean(json.load(h))
                except ValueError as e:
                    out[rel] = None
                    print('BAD JSON', p, e, file=sys.stderr)
    return out

def text(v):
    return json.dumps(v, sort_keys=True)

def diff(u, p, path, rows):
    if isinstance(u, dict) and isinstance(p, dict):
        for k in sorted(set(u) | set(p)):
            here = path + [k]
            if k not in u:
                rows.append(('PRD1_ONLY', here, '', text(p[k])))
            elif k not in p:
                rows.append(('UAT_ONLY', here, text(u[k]), ''))
            else:
                diff(u[k], p[k], here, rows)
    elif text(u) != text(p):
        rows.append(('CHANGED', path, text(u), text(p)))

uat, prd = load(sys.argv[1]), load(sys.argv[2])
print('JSON files: UAT=%d PRD1=%d common=%d' % (len(uat), len(prd), len(set(uat) & set(prd))), file=sys.stderr)

w = csv.writer(sys.stdout, lineterminator='\n')
w.writerow(['status', 'file', 'path', 'uat_value', 'prd1_value'])
for f in sorted(set(uat) | set(prd)):
    if f not in uat:
        w.writerow(['FILE_PRD1_ONLY', f, '', '', ''])
    elif f not in prd:
        w.writerow(['FILE_UAT_ONLY', f, '', '', ''])
    elif uat[f] is None or prd[f] is None:
        w.writerow(['BAD_JSON', f, '', '', ''])
    else:
        rows = []
        diff(uat[f], prd[f], [], rows)
        for status, path, a, b in rows:
            w.writerow([status, f, ' > '.join(path), a, b])

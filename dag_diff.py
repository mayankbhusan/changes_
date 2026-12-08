import json, os, re, sys

def load(root):
    out = {}
    for d, dirs, files in os.walk(root):
        dirs[:] = [x for x in dirs if 'backup' not in x.lower()]
        for f in files:
            if not f.endswith('.json'):
                continue
            p = os.path.join(d, f)
            try:
                with open(p) as h:
                    data = json.load(h)
            except ValueError as e:
                print('BAD JSON', p, e, file=sys.stderr)
                continue
            items = data.items() if isinstance(data, dict) else [('<file>', data)]
            for k, v in items:
                s = json.dumps(v, sort_keys=True)
                out[(os.path.relpath(p, root), k)] = re.sub(r'(?i)prd1|uat', 'ENV', s)
    return out

uat, prd = load(sys.argv[1]), load(sys.argv[2])
print('status,file,key')
for key in sorted(set(uat) | set(prd)):
    if key not in uat:
        status = 'PRD1_ONLY'
    elif key not in prd:
        status = 'UAT_ONLY'
    elif uat[key] != prd[key]:
        status = 'CHANGED'
    else:
        continue
    print('%s,"%s","%s"' % (status, key[0], key[1]))

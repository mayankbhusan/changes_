import sys, os, re, csv, json, copy, difflib, collections

STR = re.compile(r'"(?:[^"\\]|\\.)*"')
def delta(l):
    t = STR.sub('""', l); return t.count('{') - t.count('}')
def read(p): return open(p, 'rb').read().decode('utf-8')
def jload(t): return json.loads(t.lstrip('﻿'))

def product_span(lines, product):
    pre = re.compile(r'^\s*"%s"\s*:\s*\{\s*$' % re.escape(product))
    ps = [i for i, l in enumerate(lines) if pre.match(l)]
    if len(ps) != 1: return None
    pi = ps[0]; d = 0; da = []
    for i in range(pi, len(lines)):
        d += delta(lines[i]); da.append(d)
        if d == 0: return pi, i, da
    return None

def remove_one(lines, product, svc):
    sp = product_span(lines, product)
    if not sp: return 'product not found once'
    pi, pe, da = sp
    sre = re.compile(r'^\s*"%s"\s*:\s*\{' % re.escape(svc))
    hits = [i for i in range(pi + 1, pe) if sre.match(lines[i]) and da[i - pi - 1] == 1]
    if len(hits) != 1: return 'service found %d times' % len(hits)
    i = hits[0]
    j = next(k for k in range(i, pe) if da[k - pi] == 1)
    has_prev = i - 1 > pi
    is_last = not lines[j].rstrip().endswith(',')
    others = sum(1 for k in range(pi + 1, pe) if da[k - pi] == 1) - 1
    if others < 1: return 'would leave product empty'
    del lines[i:j + 1]
    if is_last:
        lines[i - 1] = lines[i - 1].rstrip().rstrip(',')
    return None

def main(base, csvf, out):
    want = collections.OrderedDict(); bad = 0; tot = 0
    for r in csv.DictReader(open(csvf)):
        want.setdefault(r['also_in_monthly_file'], []).append(r['service'])
    for rel, svcs in want.items():
        try:
            txt = read(os.path.join(base, rel))
            crlf = '\r\n' in txt
            if crlf and txt.count('\n') != txt.count('\r\n'):
                print('CHECK  %-55s mixed line endings' % rel); bad += 1; continue
            eol = '\r\n' if crlf else '\n'
            lines = txt.replace('\r\n', '\n').split('\n')
            j0 = jload(txt); exp = copy.deepcopy(j0); err = None
            for s in svcs:
                prods = [p for p, d in j0.items() if s in d]
                if len(prods) != 1: err = '%s: in %d products' % (s, len(prods)); break
                e = remove_one(lines, prods[0], s)
                if e: err = '%s: %s' % (s, e); break
                del exp[prods[0]][s]
            if err: print('CHECK  %-55s %s' % (rel, err)); bad += 1; continue
            new = eol.join(lines)
            try: nj = jload(new)
            except Exception as e: print('CHECK  %-55s invalid JSON %s' % (rel, e)); bad += 1; continue
            same = json.dumps(nj) == json.dumps(exp)
            a = txt.replace('\r\n', '\n').split('\n'); b = new.replace('\r\n', '\n').split('\n')
            d = [x for x in difflib.ndiff(a, b) if x[:2] in ('+ ', '- ')]
            add = [x[2:] for x in d if x[0] == '+']
            ok = same and all(x == x.rstrip() for x in add) and len(add) <= len(svcs)
            print('%-6s %-55s -%d services json_equal=%s changed_lines_added=%d' % ('OK' if ok else 'CHECK', rel, len(svcs), same, len(add)))
            if not ok: bad += 1; continue
            op = os.path.join(out, rel); os.makedirs(os.path.dirname(op), exist_ok=True)
            open(op, 'wb').write(new.encode('utf-8')); tot += len(svcs)
        except Exception as e:
            print('CHECK  %-55s unexpected %r' % (rel, e)); bad += 1
    print('\nSERVICES REMOVED:', tot, ' FILES NEEDING CHECK:', bad)

if len(sys.argv) != 4:
    print('usage: python3 remove_services.py <base_dir> <dup_kedw_vs_monthly.csv> <out_dir>'); sys.exit(1)
main(*sys.argv[1:])

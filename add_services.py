import sys, os, re, json, copy, difflib, collections

def read(p):
    with open(p, 'rb') as f:
        return f.read().decode('utf-8')

def jload(t):
    return json.loads(t.lstrip('﻿'))

def lead(s):
    return s[:len(s) - len(s.lstrip(' \t'))]

def w(s):
    """indent width, tab = 4 columns (files mix tabs and spaces)"""
    return len(lead(s).expandtabs(4))

CLOSE = ('}', '},')

def find_block(lines, product, svc):
    """text lines of one service inside a product (last match wins)"""
    pre = re.compile(r'^\s*"%s"\s*:\s*\{\s*$' % re.escape(product))
    sre = re.compile(r'^\s*"%s"\s*:\s*\{' % re.escape(svc))
    ps = [i for i, l in enumerate(lines) if pre.match(l)]
    if len(ps) != 1:
        return None, 'product line found %d times' % len(ps)
    pi = ps[0]; pw = w(lines[pi])
    pe = next((i for i in range(pi + 1, len(lines))
               if w(lines[i]) == pw and lines[i].strip() in CLOSE), None)
    if pe is None:
        return None, 'product end not found'
    hits = [i for i in range(pi + 1, pe) if sre.match(lines[i])]
    if not hits:
        return None, 'service not found'
    i = hits[-1]; kw = w(lines[i])
    if lines[i].count('{') == lines[i].count('}'):
        j = i
    else:
        j = next((k for k in range(i + 1, pe)
                  if w(lines[k]) == kw and lines[k].strip() in CLOSE), None)
        if j is None:
            return None, 'service end not found'
    return (lines[i:j + 1], kw, pw), None

def main(base, prd1, out, listing):
    todo = collections.OrderedDict()
    for line in open(listing):
        s = line.strip()
        if ' > ' in s:
            prod, svc = [x.strip() for x in s.split(' > ', 1)]
            todo[cur].append((prod, svc))
        else:
            m = re.search(r'(dag_config\S*?/\S+?\.json)', s)
            if m:
                cur = m.group(1); todo.setdefault(cur, [])
    tot = collections.Counter(); bad = 0; report = []
    for rel, items in todo.items():
      try:
        folder = rel.split('/')[0]
        bp, pp = os.path.join(base, rel), os.path.join(prd1, rel)
        if not (os.path.exists(bp) and os.path.exists(pp)):
            print('CHECK  %-60s file missing in base or prd1' % rel); bad += 1; continue
        btxt, ptxt = read(bp), read(pp)
        crlf = '\r\n' in btxt
        if crlf and btxt.count('\n') != btxt.count('\r\n'):
            print('CHECK  %-60s mixed line endings in base' % rel); bad += 1; continue
        eol = '\r\n' if crlf else '\n'
        blines = btxt.replace('\r\n', '\n').split('\n')
        plines = ptxt.replace('\r\n', '\n').split('\n')
        bj, pj = jload(btxt), jload(ptxt)
        exp = copy.deepcopy(bj); added = 0; skipped = 0; fail = None
        for prod, svc in items:
            if svc in bj.get(prod, {}):
                skipped += 1; report.append((rel, prod, svc, 'SKIP already in base')); continue
            if svc not in pj.get(prod, {}):
                fail = '%s not in prd1' % svc; break
            blk, err = find_block(plines, prod, svc)
            if err:
                fail = '%s: prd1 %s' % (svc, err); break
            bl, kw, ppw = blk
            pi = [i for i, l in enumerate(blines)
                  if re.match(r'^\s*"%s"\s*:\s*\{\s*$' % re.escape(prod), l)]
            if len(pi) != 1:
                fail = '%s: product line in base found %d times' % (prod, len(pi)); break
            pi = pi[0]; bpw = w(blines[pi])
            pe = next((i for i in range(pi + 1, len(blines))
                       if w(blines[i]) == bpw and blines[i].strip() in CLOSE), None)
            if pe is None or pe == pi + 1:
                fail = '%s: cannot place (empty or unclosed product)' % prod; break
            sw = min(w(blines[i]) for i in range(pi + 1, pe) if blines[i].strip())
            cand = [i for i in range(pi + 1, pe)
                    if w(blines[i]) == sw and blines[i].rstrip().endswith(('}', '},'))]
            if not cand:
                fail = '%s: cannot find last service in base' % prod; break
            last = cand[-1]
            pstep = kw - ppw; bstep = sw - bpw
            if pstep <= 0 or bstep <= 0 or bstep % pstep:
                fail = '%s: indent step differs between base and prd1' % svc; break
            mult = bstep // pstep
            if not blines[last].rstrip().endswith(','):
                blines[last] = blines[last].rstrip() + ','
            new = []
            for l in bl:
                body = l.strip()
                new.append(' ' * (sw + (w(l) - kw) * mult) + body)
            new[-1] = new[-1].rstrip(',')
            blines[last + 1:last + 1] = new
            exp.setdefault(prod, {})[svc] = pj[prod][svc]
            added += 1
            report.append((rel, prod, svc, 'ADDED'))
        if fail:
            print('CHECK  %-60s %s' % (rel, fail)); bad += 1; continue
        if not added:
            print('SKIP   %-60s nothing to add' % rel); continue
        newtxt = eol.join(blines)
        try:
            nj = jload(newtxt)
        except Exception as e:
            print('CHECK  %-60s result is not valid JSON: %s' % (rel, e)); bad += 1; continue
        same = json.dumps(nj) == json.dumps(exp)
        a = btxt.replace('\r\n', '\n').split('\n'); b = newtxt.replace('\r\n', '\n').split('\n')
        d = [x for x in difflib.ndiff(a, b) if x[:2] in ('+ ', '- ')]
        rem = sum(1 for x in d if x[0] == '-')
        trail = sum(1 for x in d if x[0] == '+' and x[2:] != x[2:].rstrip())
        tabs_mix = sum(1 for x in d if x[0] == '+' and ('\t' in lead(x[2:]) and ' ' in lead(x[2:])))
        products = len(set(p for r, p, s, st in report if r == rel and st == 'ADDED'))
        ok = same and trail == 0 and tabs_mix == 0 and rem <= products
        print('%-6s %-60s +%d services  json_equal=%s  removed_lines=%d trailing_spaces=%d'
              % ('OK' if ok else 'CHECK', rel, added, same, rem, trail))
        if not ok:
            bad += 1; continue
        op = os.path.join(out, rel); os.makedirs(os.path.dirname(op), exist_ok=True)
        with open(op, 'wb') as f:
            f.write(newtxt.encode('utf-8'))
        tot[folder] += added
      except Exception as e:
        print('CHECK  %-60s unexpected: %r' % (rel, e)); bad += 1
    with open('added_services_report.csv', 'w') as f:
        f.write('file,product,service,status\n')
        for r in report: f.write(','.join(r) + '\n')
    print('\nSERVICES ADDED per folder:', dict(tot), ' TOTAL', sum(tot.values()))
    print('FILES NEEDING CHECK:', bad)

if __name__ == '__main__':
    if len(sys.argv) != 5:
        print('usage: python3 add_services.py <base_dir> <prd1_dir> <out_dir> <prd1_only_services.txt>'); sys.exit(1)
    main(*sys.argv[1:])

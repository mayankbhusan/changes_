#!/usr/bin/env python3
"""
merge3.py - 3-way merge of FDP dependency-config JSON files, with an independent safety check.
Use it to clear PR merge conflicts: it combines
   BASE   = file as it was when your branch was created   (e.g. repo_dags)
   MINE   = your file now                                  (e.g. repo_r2)
   THEIRS = the CURRENT file on the target branch catalyst/main (downloaded from ADO)
into one file that has THEIR change AND YOUR change. Text-level merge (formatting kept exactly),
then the result is parsed as JSON and every service / table is re-checked against the 3 inputs.

Usage:
  python3 merge3.py <base_dir> <mine_dir> <theirs_dir> <out_dir> <relpath> [<relpath> ...] [--auto]
  python3 merge3.py <base_dir> <mine_dir> <theirs_dir> <out_dir> --all [--auto]
      --all = do it for EVERY file your folder changed vs base; <out_dir> (must be new/empty) then holds exactly
      the files to upload to a NEW branch made from the current target branch. Files main did not touch are copied
      from MINE, files main also changed are merged+verified, anything unsafe is listed and NOT copied.

  relpath example: dag_config/product/sub_ldgr_dependency_config.json
  (the same relative path must exist under all three dirs)

Per file it prints one status:
  THEIRS UNCHANGED   target did not change the file -> it cannot be the conflict, nothing written
  MERGED OK          clean merge AND verified      -> written to <out_dir>/<relpath>   (upload this one)
  CONFLICTS n        both changed the same lines   -> written to <out_dir>/<relpath>.CONFLICT (NEVER upload)
  VERIFY FAILED      merged text disagrees with the check -> written to <out_dir>/<relpath>.UNVERIFIED (NEVER upload)
--auto: resolves ONLY these two safe patterns, anything else stays a conflict:
  (1) both sides only ADDED tables to the same "dependencies" line  -> their tables + the ones you added
      (if either side REMOVED a table it stays a conflict for you to review)
  (2) both sides appended new services at the end of the same product -> your new services, then theirs
  Run without --auto first to see the conflicts. (--auto-deps is accepted as an alias.)
Writes only inside <out_dir>. Never changes the input folders.
"""
import difflib, json, os, re, sys

DEP = re.compile(r'^(\s*"dependencies"\s*:\s*")([^"]*)(".*)$', re.S)


def read(path):
    with open(path, 'rb') as f:
        text = f.read().decode('utf-8')
    return text, re.findall(r'[^\n]*\n|[^\n]+', text)


def changes(base, other):
    sm = difflib.SequenceMatcher(None, base, other, autojunk=False)
    return [(i1, i2, other[j1:j2]) for tag, i1, i2, j1, j2 in sm.get_opcodes() if tag != 'equal']


def apply(base, s, e, chs):
    out, p = [], s
    for i1, i2, new in chs:
        out += base[p:i1]
        out += new
        p = i2
    out += base[p:e]
    return out


def tables(v):
    return [t.strip() for t in v.split(',') if t.strip()]


def auto_dep(bseg, aseg, tseg):
    if not (len(bseg) == len(aseg) == len(tseg) == 1):
        return None
    mb, ma, mt = DEP.match(bseg[0]), DEP.match(aseg[0]), DEP.match(tseg[0])
    if not (mb and ma and mt):
        return None
    tb, ta, tt = tables(mb.group(2)), tables(ma.group(2)), tables(mt.group(2))
    if (set(tb) - set(ta)) or (set(tb) - set(tt)):
        return None
    res = list(tt)
    res += [t for t in ta if t not in set(tb) and t not in res]
    return [mt.group(1) + ','.join(res) + mt.group(3)]


def auto_append(bseg, aseg, tseg):
    # shape B: both sides INSERTED new service blocks at the same spot (base side of the conflict is empty);
    # the closing brace after the conflict (not part of it) closes the last new block of each side
    if len(bseg) == 0 and len(aseg) >= 2 and len(tseg) >= 2:
        if aseg[0].strip() != '},' or aseg[0] != tseg[0]:
            return None
        for seg in (aseg, tseg):
            lastl = seg[-1].strip()
            if lastl.endswith(',') or lastl.startswith('}'):
                return None
        a = aseg if aseg[-1].endswith('\n') else aseg[:-1] + [aseg[-1] + '\n']
        return a + [aseg[0]] + tseg[1:]
    # shape A: base closing brace line was replaced by both sides
    if len(bseg) != 1 or bseg[0].strip() != '}' or len(aseg) < 2 or len(tseg) < 2:
        return None
    first = bseg[0].rstrip('\r\n') + ','
    if aseg[0].rstrip('\r\n') != first or tseg[0].rstrip('\r\n') != first:
        return None
    if aseg[-1].strip() != '}' or tseg[-1].strip() != '}':
        return None
    last = aseg[-1].rstrip('\r\n')
    nl = aseg[-1][len(last):] or '\n'
    return aseg[:-1] + [last + ',' + nl] + tseg[1:]


def merge_lines(base, a, b, auto):
    allc = sorted([('a',) + c for c in changes(base, a)] + [('b',) + c for c in changes(base, b)],
                  key=lambda c: (c[1], c[2], c[0]))
    out, conflicts, pos, i = [], [], 0, 0
    while i < len(allc):
        grp = [allc[i]]
        s, e = allc[i][1], allc[i][2]
        i += 1
        while i < len(allc):
            n, last = allc[i], grp[-1]
            if n[1] < e or (n[1] == e and (n[1] == n[2] or last[1] == last[2])):
                grp.append(n)
                e = max(e, n[2])
                i += 1
            else:
                break
        out += base[pos:s]
        pos = e
        ga = [(c[1], c[2], c[3]) for c in grp if c[0] == 'a']
        gb = [(c[1], c[2], c[3]) for c in grp if c[0] == 'b']
        ra = apply(base, s, e, ga) if ga else None
        rb = apply(base, s, e, gb) if gb else None
        if ra is None or rb is None or ra == rb:
            out += ra if ra is not None else rb
            continue
        fixed = (auto_dep(base[s:e], ra, rb) or auto_append(base[s:e], ra, rb)) if auto else None
        if fixed is not None:
            out += fixed
            continue
        fix = lambda L: L if (not L or L[-1].endswith('\n')) else L[:-1] + [L[-1] + '\n']
        conflicts.append((len(out) + 1, base[s:e], ra, rb))
        out += ['<<<<<<< MINE\n'] + fix(ra) + ['=======\n'] + fix(rb) + ['>>>>>>> THEIRS\n']
    out += base[pos:]
    return out, conflicts


def svc_of(lines_before):
    for ln in reversed(lines_before):
        m = re.match(r'^\s*"([^"]+)"\s*:\s*\{\s*$', ln)
        if m and not ln.startswith('{'):
            if re.match(r'^\s*"[A-Z0-9_]+-', ln) or ln.count('\t') + len(ln) - len(ln.lstrip(' ')) > 1:
                return m.group(1)
    return '?'


def show_conflict(n, c, merged_lines):
    start, bseg, aseg, tseg = c
    print('  conflict %d near line %d, service %s' % (n, start, svc_of(merged_lines[:start])))
    names = lambda seg: re.findall(r'^\s*"([^"]+)"\s*:\s*\{', ''.join(seg), re.M)
    if max(len(bseg), len(aseg), len(tseg)) > 3:
        nb = set(names(bseg))
        print('    BASE   %d lines' % len(bseg))
        print('    MINE   %d lines, new services: %s' % (len(aseg), [x for x in names(aseg) if x not in nb]))
        print('    THEIRS %d lines, new services: %s' % (len(tseg), [x for x in names(tseg) if x not in nb]))
        return
    for name, seg in (('BASE  ', bseg), ('MINE  ', aseg), ('THEIRS', tseg)):
        if len(seg) == 1 and DEP.match(seg[0]):
            print('    %s dependencies: %s' % (name, ','.join(tables(DEP.match(seg[0]).group(2)))))
        else:
            for ln in seg[:6]:
                print('    %s %s' % (name, ln.rstrip()[:300]))
    if all(len(s) == 1 and DEP.match(s[0]) for s in (bseg, aseg, tseg)):
        tb, ta, tt = [set(tables(DEP.match(s[0]).group(2))) for s in (bseg, aseg, tseg)]
        print('    mine  adds %s | removes %s' % (sorted(ta - tb), sorted(tb - ta)))
        print('    theirs adds %s | removes %s' % (sorted(tt - tb), sorted(tb - tt)))


def verify(B, A, T, M):
    prob = []

    def d(x, p):
        return x.get(p) if isinstance(x.get(p), dict) else {}
    for p in sorted(set(B) | set(A) | set(T) | set(M)):
        b, a, t, m = d(B, p), d(A, p), d(T, p), d(M, p)
        sb, sa, st, sm = set(b), set(a), set(t), set(m)
        exp = (sb | (sa - sb) | (st - sb)) - (sb - sa) - (sb - st)
        for s in sorted((sb - sa) & st):
            if t[s] != b[s]:
                prob.append('%s > %s removed by MINE but modified by THEIRS (check)' % (p, s))
        for s in sorted((sb - st) & sa):
            if a[s] != b[s]:
                prob.append('%s > %s removed by THEIRS but modified by MINE (check)' % (p, s))
        for s in sorted(exp - sm):
            prob.append('%s > %s missing in merged' % (p, s))
        for s in sorted(sm - exp):
            prob.append('%s > %s should not be in merged' % (p, s))
        for s in sorted(exp & sm):
            vb, va, vt, vm = b.get(s, {}), a.get(s, {}), t.get(s, {}), m[s]
            for f in sorted(set(vb) | set(va) | set(vt) | set(vm)):
                fb, fa, ft, fm = vb.get(f), va.get(f), vt.get(f), vm.get(f)
                if f == 'dependencies' and all(isinstance(x, str) for x in (fa, ft, fm)):
                    sB = set(tables(fb)) if isinstance(fb, str) else set()
                    sA, sT, sM = set(tables(fa)), set(tables(ft)), set(tables(fm))
                    e = (sB | (sA - sB) | (sT - sB)) - (sB - sA) - (sB - sT)
                    if sM != e:
                        prob.append('%s > %s dependencies: missing %s extra %s' % (p, s, sorted(e - sM), sorted(sM - e)))
                else:
                    e = ft if fa == fb else fa if ft == fb else fa if fa == ft else '<<conflict>>'
                    if fm != e:
                        prob.append('%s > %s field %s differs from expected' % (p, s, f))
    return prob


def count(base, other):
    sm = difflib.SequenceMatcher(None, base, other, autojunk=False)
    r = a = 0
    for tag, i1, i2, j1, j2 in sm.get_opcodes():
        if tag != 'equal':
            r += i2 - i1
            a += j2 - j1
    return r, a


def process(rel, bd, md, td, od, auto):
    """Merge one file. Returns MERGED / THEIRS_UNCHANGED / MINE_UNCHANGED / CONFLICT / FAILED / ERROR."""
    print('== ' + rel)
    try:
        (bt, bl), (mt, ml), (tt, tl) = [read(os.path.join(d, rel)) for d in (bd, md, td)]
    except (IOError, OSError, UnicodeDecodeError) as ex:
        print('  CANNOT READ:', ex)
        return 'ERROR'
    print('  base->mine : -%d +%d lines (the PR diff for this file should show about the same)' % count(bl, ml))
    print('  base->theirs: -%d +%d lines (what changed on the target branch)' % count(bl, tl))
    if tl == bl:
        print('  THEIRS UNCHANGED - target did not change this file, so it is not the conflict. Nothing written.')
        return 'THEIRS_UNCHANGED'
    if ml == bl:
        print('  MINE UNCHANGED - take theirs as is. Nothing written.')
        return 'MINE_UNCHANGED'
    out, conf = merge_lines(bl, ml, tl, auto)
    dst = os.path.join(od, rel)
    os.makedirs(os.path.dirname(dst), exist_ok=True)
    for old in (dst, dst + '.CONFLICT', dst + '.UNVERIFIED'):
        if os.path.exists(old):
            os.remove(old)
    if conf:
        with open(dst + '.CONFLICT', 'w', encoding='utf-8', newline='') as f:
            f.write(''.join(out))
        print('  CONFLICTS %d  -> %s.CONFLICT (do NOT upload)' % (len(conf), dst))
        for n, c in enumerate(conf[:12], 1):
            show_conflict(n, c, out)
        if len(conf) > 12:
            print('  ... %d more conflicts not shown (if this is many, the BASE file is probably not the right one)' % (len(conf) - 12))
        return 'CONFLICT'
    text = ''.join(out)
    try:
        prob = verify(json.loads(bt), json.loads(mt), json.loads(tt), json.loads(text))
    except ValueError as ex:
        prob = ['merged text is not valid JSON: %s' % ex]
    if prob:
        with open(dst + '.UNVERIFIED', 'w', encoding='utf-8', newline='') as f:
            f.write(text)
        print('  VERIFY FAILED (%d problems) -> %s.UNVERIFIED (do NOT upload)' % (len(prob), dst))
        for x in prob[:25]:
            print('    ' + x)
        return 'FAILED'
    with open(dst, 'w', encoding='utf-8', newline='') as f:
        f.write(text)
    mm, tj = json.loads(text), json.loads(tt)
    print('  MERGED OK -> %s   (services: base %d, mine %d, theirs %d, merged %d)' % (
        dst, sum(len(v) for v in json.loads(bt).values()), sum(len(v) for v in json.loads(mt).values()),
        sum(len(v) for v in tj.values()), sum(len(v) for v in mm.values())))
    return 'MERGED'


def find_root(d):
    for root, dirs, _ in os.walk(d):
        if any(x.startswith('dag_config') for x in dirs):
            return root
        if root[len(d):].count(os.sep) >= 4:
            dirs[:] = []
    return d


def rd(path):
    if not os.path.isfile(path):
        return None
    with open(path, 'rb') as f:
        return f.read()


def all_mode(bd, md, td, od, auto):
    """Every file that YOUR folder changed vs BASE, compared with the current target branch."""
    root = find_root(td)
    if root != td:
        print('theirs folder: using %s' % root)
        td = root
    if os.path.exists(od) and os.listdir(od):
        sys.exit('%s already exists and is not empty - choose a new name' % od)
    rels = []
    for r, _, files in os.walk(md):
        for fn in sorted(files):
            if fn.endswith('.json'):
                rels.append(os.path.relpath(os.path.join(r, fn), md))
    rels.sort()
    res = {}
    for rel in rels:
        M, B, T = rd(os.path.join(md, rel)), rd(os.path.join(bd, rel)), rd(os.path.join(td, rel))
        if B is not None and M == B:
            continue
        dst = os.path.join(od, rel)
        if T is None and B is not None:
            res.setdefault('DELETED_ON_MAIN', []).append(rel)
            print('!! %s exists in base but NOT on main (deleted there?) - NOT copied, tell me' % rel)
        elif T is None or (B is not None and T == B):
            os.makedirs(os.path.dirname(dst), exist_ok=True)
            with open(dst, 'wb') as f:
                f.write(M)
            res.setdefault('MINE_ONLY' if T is not None else 'NEW_FILE', []).append(rel)
        elif T == M:
            res.setdefault('ALREADY_ON_MAIN', []).append(rel)
        elif B is None:
            res.setdefault('ADDED_IN_BOTH', []).append(rel)
            print('!! %s is new in your folder AND on main with different content - NOT copied, tell me' % rel)
        else:
            res.setdefault(process(rel, bd, md, td, od, auto), []).append(rel)
    print()
    print('==== SUMMARY (files your folder changed vs base: %d)' % sum(len(v) for v in res.values()))
    for k in ('MINE_ONLY', 'NEW_FILE', 'MERGED', 'ALREADY_ON_MAIN', 'CONFLICT', 'FAILED', 'ERROR', 'DELETED_ON_MAIN', 'ADDED_IN_BOTH'):
        if k in res:
            print('%-16s %3d' % (k, len(res[k])))
    for rel in res.get('MERGED', []):
        print('  main ALSO changed, merged: ' + rel)
    for k in ('ALREADY_ON_MAIN', 'CONFLICT', 'FAILED', 'ERROR'):
        for rel in res.get(k, []):
            print('  %s: %s' % (k, rel))
    bad = sum(len(res.get(k, [])) for k in ('CONFLICT', 'FAILED', 'ERROR', 'DELETED_ON_MAIN', 'ADDED_IN_BOTH'))
    n = sum(len(res.get(k, [])) for k in ('MINE_ONLY', 'NEW_FILE', 'MERGED'))
    print('FILES READY TO UPLOAD in %s: %d' % (od, n))
    print('ALL OK' if not bad else 'FILES NEEDING ATTENTION: %d (do NOT upload until they are sorted out)' % bad)
    sys.exit(2 if bad else 0)


def main():
    args = [x for x in sys.argv[1:] if x not in ('--auto', '--auto-deps', '--all')]
    auto = '--auto' in sys.argv or '--auto-deps' in sys.argv
    if len(args) < 4 or (len(args) < 5 and '--all' not in sys.argv):
        print(__doc__)
        sys.exit(1)
    bd, md, td, od = args[:4]
    if '--all' in sys.argv:
        all_mode(bd, md, td, od, auto)
    bad = 0
    for rel in args[4:]:
        if process(rel, bd, md, td, od, auto) in ('ERROR', 'CONFLICT', 'FAILED'):
            bad += 1
    print('ALL OK' if not bad else 'FILES NEEDING ATTENTION: %d' % bad)
    sys.exit(2 if bad else 0)


if __name__ == '__main__':
    main()

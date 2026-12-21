#!/usr/bin/env python3
"""
collect_changed.py - copy ONLY the files that differ between two folders into a new folder.
Safe replacement for the shell for-loop (handles spaces in names, never writes outside <out_dir>).

Usage:
    python3 collect_changed.py <new_dir> <old_dir> <out_dir>
Example (files changed in round 2):
    python3 collect_changed.py repo_r2 repo_final upload_r2
<out_dir> must not exist yet (or be empty). Paths inside <out_dir> mirror <new_dir>
(e.g. upload_r2/dag_config/product/acct_dependency_config.json) = the folder names to use in ADO.
"""
import os, shutil, sys


def main():
    if len(sys.argv) != 4:
        print(__doc__)
        sys.exit(1)
    new, old, out = sys.argv[1:4]
    for d in (new, old):
        if not os.path.isdir(d):
            sys.exit('not a folder: ' + d)
    if os.path.exists(out) and os.listdir(out):
        sys.exit('%s already exists and is not empty - choose a new name' % out)
    n = 0
    for root, _, files in os.walk(new):
        for fn in sorted(files):
            if not fn.endswith('.json'):
                continue
            p = os.path.join(root, fn)
            rel = os.path.relpath(p, new)
            q = os.path.join(old, rel)
            if os.path.exists(q) and open(p, 'rb').read() == open(q, 'rb').read():
                continue
            dst = os.path.join(out, rel)
            os.makedirs(os.path.dirname(dst), exist_ok=True)
            shutil.copyfile(p, dst)
            print('CHANGED' if os.path.exists(q) else 'NEW    ', rel)
            n += 1
    print('%d file(s) copied to %s' % (n, out))


if __name__ == '__main__':
    main()

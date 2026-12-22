#!/usr/bin/env python3
"""
diff_counts.py - READ-ONLY. For every file in <upload_dir> print the "-removed +added" line counts that the
ADO PR "Files" tab should show for it. Compare these numbers with the PR after the upload.

Usage:
    python3 diff_counts.py <upload_dir> <base_dir> [<main_dir> ...]
Reference file for the comparison = the same relative path in the first <main_dir> that has it
(files we merged with main), otherwise in <base_dir> (the original repo copy). A file that is in neither is NEW.
Example:
    python3 diff_counts.py upload_r3 repo_dags main_latest main_few
"""
import os, subprocess, sys


def main():
    if len(sys.argv) < 3:
        print(__doc__)
        sys.exit(1)
    up, base, mains = sys.argv[1], sys.argv[2], sys.argv[3:]
    n = 0
    for root, _, files in sorted(os.walk(up)):
        for fn in sorted(files):
            if not fn.endswith('.json'):
                continue
            rel = os.path.relpath(os.path.join(root, fn), up)
            ref, kind = None, None
            for m in mains:
                if os.path.exists(os.path.join(m, rel)):
                    ref, kind = os.path.join(m, rel), 'main:' + m
                    break
            if ref is None and os.path.exists(os.path.join(base, rel)):
                ref, kind = os.path.join(base, rel), 'base'
            if ref is None:
                print('NEW FILE                     %s' % rel)
                continue
            out = subprocess.run(['diff', ref, os.path.join(up, rel)], capture_output=True, text=True).stdout
            rem = sum(1 for l in out.splitlines() if l.startswith('<'))
            add = sum(1 for l in out.splitlines() if l.startswith('>'))
            print('-%-5d +%-5d (vs %-12s) %s' % (rem, add, kind.split(':')[0] if kind.startswith('main') else kind, rel))
            n += 1
    print('%d file(s) compared' % n)


if __name__ == '__main__':
    main()

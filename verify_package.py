from pathlib import Path
import hashlib, json, sys

base = Path(__file__).resolve().parent
expected = json.loads((base / 'manifest.json').read_text(encoding='utf8'))
for name, digest in expected.items():
    file = (base / name).resolve()
    if not file.is_relative_to(base) or not file.is_file() or hashlib.sha256(file.read_bytes()).hexdigest() != digest:
        raise SystemExit('Mismatch: ' + name)

if '--strict' in sys.argv[1:]:
    allowed = set(expected.keys()) | {'manifest.json'}
    extras = []
    for p in base.rglob('*'):
        if not p.is_file():
            continue
        rel = p.relative_to(base).as_posix()
        if '__pycache__/' in rel or rel.endswith('.pyc') or rel.startswith('.git/') or rel == 'evidence30.json':
            continue
        if rel not in allowed:
            extras.append(rel)
    if extras:
        raise SystemExit('Unexpected extra files: ' + ', '.join(sorted(extras)[:10]))

print('SHA-256 OK:', len(expected))

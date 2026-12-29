#!/usr/bin/env bash
set -euo pipefail

here=$(cd "$(dirname "$0")/.." && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

cat > "$work/exports.map" <<'EOF'
# APPLE_EXPORT: __ZN5zlink4core*
# APPLE_EXPORT: __ZN5zlink6detail*
EOF

cat > "$work/fake-nm" <<'EOF'
#!/bin/sh
cat <<'SYMBOLS'
__ZN5zlink4core3RunEv T 0 1
__ZN5zlink6detail4ReadEv T 0 1
__ZN5zlink9internal3RunEv T 0 1
SYMBOLS
EOF
chmod +x "$work/fake-nm"
: > "$work/archive.a"

NM="$work/fake-nm" "$here/static_archive_public_symbols.sh" \
    "$work/exports.map" _ "$work/archive.a" > "$work/actual"

cat > "$work/expected" <<'EOF'
__ZN5zlink4core3RunEv
__ZN5zlink6detail4ReadEv
EOF
diff -u "$work/expected" "$work/actual"

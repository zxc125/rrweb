#!/usr/bin/env bash
# [p27] Stage @prism-obs/rrweb for publishing WITHOUT touching the workspace.
#
# Why the dance: the monorepo's internal packages depend on the workspace
# name "rrweb" — renaming packages/rrweb would break them (and pollute the
# upstream shadow-track diff). npm has no rename-on-publish, so this script
# rewrites name/version into a staging copy and produces a publish-ready
# npm tarball. It does NOT publish — the actual `npm publish <tarball>` is a
# manual ops step (token must be regenerated with the new package scoped,
# see docs/决策/npm-crates发布.md on the prism upstream repo).
#
# Faithfulness rules (keep the published package a drop-in rrweb replacement):
#   - dependencies stay EXACTLY as upstream declares them (dist .d.ts imports
#     @rrweb/types / @rrweb/utils / rrweb-snapshot etc. — dropping them
#     breaks TypeScript consumers with TS2307; upstream rrweb@2.4.0 ships 8)
#   - files = dist only: the local build does not produce the upstream
#     top-level umd/ directory, so the jsdelivr/unpkg CDN fields would dangle
#     and are removed (prism consumers install from npm, not CDNs)
#   - repository/bugs/homepage point at the prism fork
#
# Usage:
#   scripts/pack-prism.sh <version>     e.g. 2.4.0-prism.1
# The dist must be built first: (cd packages/rrweb && yarn build)
#
# Output: prism-publish/<name>-<version>.tgz  +  how-to-publish hint
set -euo pipefail

VERSION="${1:?usage: pack-prism.sh <version> e.g. 2.4.0-prism.1}"
PKG_DIR="$(cd "$(dirname "$0")/../packages/rrweb" && pwd)"
OUT_DIR="$(cd "$(dirname "$0")/.." && pwd)/prism-publish"
NAME="@prism-obs/rrweb"

[ -f "$PKG_DIR/dist/rrweb.js" ] || { echo "dist missing — run (cd packages/rrweb && yarn build) first"; exit 1; }

# clean previous staging so stale dist files never leak into the tarball
rm -rf "$OUT_DIR"

node - "$PKG_DIR" "$OUT_DIR" "$NAME" "$VERSION" <<'EOF'
const { readFileSync, writeFileSync, mkdirSync, cpSync } = require('fs');
const { join } = require('path');
// `node - a b c` → argv = [node, '-', a, b, c] — skip both node and the dash
const [, , pkgDir, outDir, name, version] = process.argv;
const pkg = JSON.parse(readFileSync(join(pkgDir, 'package.json'), 'utf8'));
pkg.name = name;
pkg.version = version;
pkg.description =
  'rrweb fork (prism): opt-in MutationBuffer time slicing (asyncMutationProcessing). Base rrweb 2.4.0.';
pkg.repository = { type: 'git', url: 'git+https://github.com/zxc125/rrweb.git' };
pkg.bugs = { url: 'https://github.com/zxc125/rrweb/issues' };
pkg.homepage = 'https://github.com/zxc125/rrweb#readme';
// ship only the built dist; drop CDN fields that point at the (unbuilt) umd/ dir
pkg.files = ['dist'];
delete pkg.jsdelivr;
delete pkg.unpkg;
delete pkg.scripts;
delete pkg.devDependencies;
delete pkg.typesVersions; // before write — ordering matters
// dependencies stay as upstream declares: dist .d.ts imports @rrweb/types,
// rrweb-snapshot etc. — dropping them breaks TS consumers (TS2307)
if (!pkg.dependencies || Object.keys(pkg.dependencies).length === 0) {
  throw new Error('upstream package.json has no dependencies — refusing to ship a package whose types cannot resolve');
}
mkdirSync(join(outDir, 'package'), { recursive: true });
writeFileSync(join(outDir, 'package', 'package.json'), JSON.stringify(pkg, null, 2));
cpSync(join(pkgDir, 'dist'), join(outDir, 'package', 'dist'), { recursive: true });
console.log(`staged ${name}@${version} at ${outDir}/package (dependencies: ${Object.keys(pkg.dependencies).join(', ')})`);
EOF

cd "$OUT_DIR/package"
TARBALL=$(npm pack 2>/dev/null | tail -1)
mv "$TARBALL" "$OUT_DIR/"
echo "staged: $OUT_DIR/$TARBALL"
echo
echo "==> manual publish step (requires npm token scoped to @prism-obs/rrweb):"
echo "    npm publish $OUT_DIR/$TARBALL --access public --tag prism"
echo "    (--tag is mandatory: prerelease versions are rejected without an explicit tag)"
echo "==> verify after publish:"
echo "    npm view $NAME versions"

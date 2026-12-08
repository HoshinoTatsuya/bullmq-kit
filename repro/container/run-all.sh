#!/bin/sh
# Runs inside the node container (compose.yml). The repository is at /repo, read-only.
#  1. installs the repro project (repro/package.json, exact versions, its own lockfile);
#  2. builds the library from /repo/src with the same tsconfig as `pnpm build` and packs it, then
#     installs the tarball: the scripts import the package exactly as a consumer does;
#  3. type-checks the scripts against the installed package;
#  4. runs every script (or those named in REPRO_SCRIPTS); the exit code is non-zero if any failed.
set -eu
export NODE_OPTIONS="--disable-warning=ExperimentalWarning"

mkdir -p /work/repro /work/kit
cd /repo/repro
cp package.json package-lock.json tsconfig.json ./*.ts /work/repro/
cp -r tenant-limit /work/repro/
cd /work/repro
npm ci --ignore-scripts --no-audit --no-fund --loglevel=error

cd /repo
cp -r src package.json tsconfig.json tsconfig.build.json README.md README.ru.md CHANGELOG.md LICENSE /work/kit/
cd /work/kit
ln -s /work/repro/node_modules node_modules
./node_modules/.bin/tsc -p tsconfig.build.json
rm node_modules
TARBALL="$(npm pack --ignore-scripts --silent)"
mkdir -p /work/repro/node_modules/@hoshinotatsuya/bullmq-kit
tar -xzf "${TARBALL}" -C /work/repro/node_modules/@hoshinotatsuya/bullmq-kit --strip-components=1

cd /work/repro
./node_modules/.bin/tsc -p tsconfig.json
# The server as it reports itself: Redis has no server_name; Valkey says server_name:valkey and keeps
# redis_version at 7.2.4 for clients, so its own version is valkey_version.
echo "versions: node $(node --version), bullmq $(node -p "require('bullmq/package.json').version"), ioredis $(node -p "require('ioredis/package.json').version"), $(node -e "
const { Redis } = require('ioredis');
const r = new Redis(process.env.REDIS_URL);
r.info('server').then((s) => {
  const f = Object.fromEntries(s.split(/\r?\n/).filter((l) => l.includes(':')).map((l) => [l.slice(0, l.indexOf(':')), l.slice(l.indexOf(':') + 1)]));
  const name = f.server_name || 'redis';
  const own = f[name + '_version'] || f.redis_version;
  console.log(own === f.redis_version ? name + ' ' + own : name + ' ' + own + ' (reports redis_version ' + f.redis_version + ')');
  r.disconnect();
});
"), @hoshinotatsuya/bullmq-kit $(node -p "require('@hoshinotatsuya/bullmq-kit/package.json').version") (built from this checkout)"

SCRIPTS="${REPRO_SCRIPTS:-counter-vs-holders bullmq-tenant-limit}"
failed=""
for script in ${SCRIPTS}; do
  echo
  echo "=== ${script}"
  if ! node "${script}.ts"; then
    failed="${failed} ${script}"
  fi
done
echo
if [ -n "${failed}" ]; then
  echo "repro FAILED:${failed}"
  exit 1
fi
echo "repro OK: ${SCRIPTS}"

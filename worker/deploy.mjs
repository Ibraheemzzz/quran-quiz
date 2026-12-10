// Deploys src/worker.js to Cloudflare via the Muse cloudflare connector.
// Run:  node deploy.mjs
// The connector's `execute` call asks for approval when it runs; approve it
// in the Muse app and the script will finish the upload + subdomain enable.
// Afterwards verify with:  curl https://quran-duel.ibraheemodah006.workers.dev/
// And run the end-to-end test:  node test-duel.mjs
import { readFileSync } from 'node:fs';
import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';

const dir = dirname(fileURLToPath(import.meta.url));
const code = readFileSync(join(dir, 'src/worker.js'), 'utf8');
const metadata = {
  main_module: 'worker.js',
  compatibility_date: '2026-12-10',
  bindings: [
    {
      type: 'durable_object_namespace',
      name: 'QURAN_DUEL_ROOM',
      class_name: 'QuranDuelRoom',
    },
  ],
  // Note: the new_sqlite_classes migration for QuranDuelRoom (tag v1) was
  // applied on the first deploy. Re-sending it fails with error 10074 once
  // Durable Objects exist, so later deploys omit migrations entirely.
};

function runExecute(js, label) {
  console.log(`== ${label} ==`);
  const res = spawnSync(
    '/opt/hatch/bin/cloudflare',
    ['execute', '--arguments-json', JSON.stringify({ code: js })],
    { encoding: 'utf8', maxBuffer: 10 * 1024 * 1024 },
  );
  if (res.stdout) console.log(res.stdout);
  if (res.stderr) console.error(res.stderr);
  if (res.status !== 0) throw new Error(`cloudflare execute exited ${res.status}`);
}

const uploadJs = `async () => {
  const code = ${JSON.stringify(code)};
  const metadata = ${JSON.stringify(metadata)};
  const form = new FormData();
  form.append('metadata', new Blob([JSON.stringify(metadata)], { type: 'application/json' }));
  form.append('worker.js', new Blob([code], { type: 'application/javascript+module' }), 'worker.js');
  return cloudflare.request({ method: 'PUT', path: \`/accounts/\${accountId}/workers/scripts/quran-duel\`, body: form });
}`;
runExecute(uploadJs, 'uploading worker script');

const subdomainJs = `async () => cloudflare.request({ method: 'POST', path: \`/accounts/\${accountId}/workers/scripts/quran-duel/subdomain\`, body: { enabled: true } })`;
runExecute(subdomainJs, 'enabling workers.dev route');

console.log('== done ==');
console.log('Verify: curl https://quran-duel.ibraheemodah006.workers.dev/');
console.log('Test:   node test-duel.mjs');

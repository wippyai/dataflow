// Fails when a class used by a view template resolves to no rule: neither the generated Tailwind
// stylesheet nor the template's own <style> block defines it. Run after build.sh.
import { readFileSync, readdirSync } from 'node:fs';
import { join, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';

const views = join(dirname(fileURLToPath(import.meta.url)), '../../src/session/views');
const index = readFileSync(join(views, '_index.yaml'), 'utf8');
const generated = index.split('# begin generated tailwind css')[1].split('# end generated tailwind css')[0];
const escape = (name) => name.replace(/[:/.[\]%]/g, (ch) => `\\${ch}`);
const missing = [];
for (const file of readdirSync(views).filter((f) => f.endsWith('.jet'))) {
  const source = readFileSync(join(views, file), 'utf8');
  const styles = [...source.matchAll(/<style>([\s\S]*?)<\/style>/g)].map((m) => m[1]).join('\n');
  const own = new Set([...styles.matchAll(/\.([A-Za-z0-9_-]+)/g)].map((m) => m[1]));
  const used = new Set();
  for (const m of source.matchAll(/class="([^"{}$]*)"/g)) m[1].split(/\s+/).filter(Boolean).forEach((c) => used.add(c));
  for (const name of used) {
    if (!own.has(name) && !generated.includes(`.${escape(name)}`) && !/^(ti|ti-[a-z0-9-]+|svg-spinner)$/.test(name)) missing.push(`${file}: ${name}`);
  }
}
if (missing.length) {
  console.error(`classes without a rule:\n${missing.join('\n')}`);
  process.exit(1);
}

// Imports a store of the first chronicle: node import.mjs <its @animalabs/chronicle folder> <old store> <new store> [rest]
// With `rest`, brings over what the old store got since it was imported to the new one.
// Stop whatever uses the old store first. Its records and blobs aren't changed; its own library opens it once.
import { createRequire } from 'node:module';
import { spawnSync } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import { catalogOf, namesIn, tool } from './catalog.mjs';

const [library, from, to, rest = ''] = process.argv.slice(2);
if (!to) throw Error('node import.mjs <@animalabs/chronicle folder> <old store> <new store>');
const { JsStore } = createRequire(import.meta.url)(path.resolve(library, 'index.js'));
const catalog = `${path.resolve(to)}.catalog.json`;
fs.writeFileSync(catalog, catalogOf(JsStore, from, namesIn(from, rest && to)));
const run = spawnSync(tool('chronicle-import'), [from, to, catalog, rest], { stdio: 'inherit' });
fs.unlinkSync(catalog);
process.exitCode = run.status ?? 1;

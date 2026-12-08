// Copies the frozen SQL schema files beside the compiled module: `tsc` does not copy assets, and
// the add-on reads them from `dist/schema` at runtime (and the packed tarball carries `dist` only).
// The files in `src/schema` are the normative copies: `tests/schema.test.mjs` pins their bytes and
// SHA-256 against the published layout.

import { cpSync, mkdirSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');

for (const driver of ['postgresql', 'mysql']) {
  const from = join(root, 'packages', 'snodra-messaging-sql', 'src', 'schema', driver);
  const to = join(root, 'packages', 'snodra-messaging-sql', 'dist', 'schema', driver);
  mkdirSync(to, { recursive: true });
  cpSync(join(from, 'V1__snodra.sql'), join(to, 'V1__snodra.sql'));
}

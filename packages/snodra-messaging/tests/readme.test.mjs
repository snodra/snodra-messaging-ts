// The repository README and the README of every published package follow the shared layout of the Snodra libraries,
// link only public pages (absolute ones in a package README, which npm shows outside the repository), name one released
// version in every install line (scripts/readme-versions.sh rewrites them on release), and show only TypeScript that CI
// compiles: every `ts` block is a `// snippet:begin <name>` … `// snippet:end` region of examples/events-service (the
// repository README and the core package README, compiled by `npm run build`) or of an add-on's tests/readme/*.ts (that
// add-on's README, compiled by `npm run typecheck` through tsconfig.readme.json).
import assert from 'node:assert/strict';
import { existsSync, readdirSync, readFileSync } from 'node:fs';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

const root = fileURLToPath(new URL('../../../', import.meta.url));
const REPOSITORY = 'https://github.com/snodra/snodra-messaging-ts';
const MASCOT =
  'https://raw.githubusercontent.com/snodra/snodra-messaging-ts/main/docs/assets/brand/svg/snodra-messaging.svg';
const CONTRIBUTING = 'Branches off `main`, conventional commits, a pull request with a green workflow.';
const COPYRIGHT = "© 2026 Guilherme D'Amoreira.";
const CORE = 'snodra-messaging';
const EXAMPLE = 'examples/events-service/src/service.ts';

const REPOSITORY_SECTIONS = [
  'What it is',
  'Install',
  'Add-ons',
  'A message type',
  'A handler',
  'An event',
  'Documentation',
  'Contributing',
  'Releases',
  'License',
];
const CORE_SECTIONS = [
  'What it is',
  'Install',
  'A message type',
  'A handler',
  'An event',
  'Documentation',
  'Contributing',
  'Releases',
  'License',
];
const PACKAGE_SECTIONS = ['What it is', 'Install', 'Usage', 'Documentation', 'Contributing', 'Releases', 'License'];
const COMPILED = new Set(['ts', 'typescript']);
const FENCE_LANGUAGES = new Set([...COMPILED, 'sh', 'text']);
const ALLOWED_PREFIXES = [
  'https://snodra.damoreira.com/',
  'https://github.com/snodra/',
  'https://raw.githubusercontent.com/snodra/',
  'https://img.shields.io/',
  'https://www.npmjs.com/',
];
const VERSION = /^(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)$/;

/** The published packages: every directory under packages/ with a package.json. */
const packages = readdirSync(`${root}packages`, { withFileTypes: true })
  .filter((entry) => entry.isDirectory() && existsSync(`${root}packages/${entry.name}/package.json`))
  .map((entry) => entry.name)
  .sort();

const readmes = () => ['README.md', ...packages.map((p) => `packages/${p}/README.md`)];

/** The file's text with `\r\n` line ends read as `\n`. */
const read = (path) => readFileSync(`${root}${path}`, 'utf8').replaceAll('\r\n', '\n');

/** The lines outside (inside: false) or inside (inside: true) the fenced code blocks. */
function lines(text, inside) {
  let fenced = false;
  return text.split('\n').filter((line) => {
    if (line.trimStart().startsWith('```')) {
      fenced = !fenced;
      return false;
    }
    return fenced === inside;
  });
}
const prose = (text) => lines(text, false).join('\n');

const sections = (text) =>
  lines(text, false)
    .filter((line) => line.startsWith('## '))
    .map((line) => line.slice(3));

/** The body of the `##` section `name`, trimmed. */
function section(text, name) {
  const start = text.indexOf(`\n## ${name}\n`);
  if (start < 0) return '';
  const after = text.slice(start + name.length + 5);
  const end = after.indexOf('\n## ');
  return (end < 0 ? after : after.slice(0, end)).trim();
}

/** The fenced blocks of `text`: the info string of each opening fence and the block's contents. */
function blocks(text) {
  const out = [];
  let current;
  for (const line of text.split('\n')) {
    const trimmed = line.trim();
    if (current === undefined) {
      if (trimmed.startsWith('```')) current = { tag: trimmed.slice(3).trim(), body: [] };
    } else if (trimmed.startsWith('```')) {
      out.push({ tag: current.tag, body: current.body.join('\n') });
      current = undefined;
    } else {
      current.body.push(line);
    }
  }
  return out;
}
const language = (tag) => tag.split(/\s/)[0];
const compiledBlocks = (text) => blocks(text).filter((b) => COMPILED.has(language(b.tag)));

/** The regions between `// snippet:begin <name>` and `// snippet:end`, each without its begin marker's indentation. */
function snippets(path) {
  const out = [];
  let current;
  let indent = '';
  for (const line of read(path).split('\n')) {
    const trimmed = line.trim();
    if (trimmed.startsWith('// snippet:begin')) {
      current = [];
      indent = line.slice(0, line.length - line.trimStart().length);
    } else if (trimmed === '// snippet:end') {
      if (current !== undefined) out.push(current.join('\n'));
      current = undefined;
    } else if (current !== undefined) {
      current.push(line.startsWith(indent) ? line.slice(indent.length) : line);
    }
  }
  return out;
}

/** Checks that `text` opens with the shared header block, line by line; returns its badge lines. */
function header(path, text, mascot, width, title) {
  const all = text.split('\n');
  const at = (i) => all[i] ?? '<end of file>';
  const fail = (i, want) =>
    assert.fail(`${path} does not open with the shared header block: line ${i + 1} is "${at(i)}", want ${want}`);
  const opening = [
    '<p align="center">',
    `  <img alt="Snodra Messaging for TypeScript mascot" src="${mascot}" width="${width}">`,
    '</p>',
    '',
    `<h1 align="center">${title}</h1>`,
    '',
    '<p align="center">',
  ];
  opening.forEach((want, i) => {
    if (at(i) !== want) fail(i, `"${want}"`);
  });
  let i = opening.length;
  const description = i;
  while (i < all.length && at(i).startsWith('  ') && !at(i).startsWith('  <')) i++;
  if (i - description < 1 || i - description > 3) fail(i, 'one to three lines of description, then "</p>"');
  for (const want of ['</p>', '', '<p align="center">']) {
    if (at(i) !== want) fail(i, `"${want}"`);
    i++;
  }
  const badges = [];
  while (i < all.length && at(i).startsWith('  <')) badges.push(at(i++));
  for (const want of ['</p>', '', '---', '']) {
    if (at(i) !== want) fail(i, `"${want}"`);
    i++;
  }
  if (!at(i).startsWith('## ')) fail(i, 'the first ## heading');
  return badges;
}

/** The snodra-messaging packages each `npm install` line of `text` names, with the version it asks for. */
function installs(path, text) {
  const out = [];
  for (const line of lines(text, true)) {
    if (!/^\s*npm (?:install|i) /.test(line)) continue;
    const code = line.split('#')[0];
    for (const field of code.trim().split(/\s+/).slice(2)) {
      if (!field.includes('snodra-messaging')) continue;
      const match = /^(snodra-messaging(?:-[a-z0-9]+)*)@(.*)$/.exec(field);
      assert.ok(match, `${path}: the install line \`${line.trim()}\` names ${field} without a version`);
      assert.match(match[2], VERSION, `${path}: the install line \`${line.trim()}\` asks for ${field}, not X.Y.Z`);
      out.push({ name: match[1], version: match[2] });
    }
  }
  return out;
}

/** The sources a README's compiled blocks may come from. */
function sources(path) {
  const pkg = /^packages\/([^/]+)\/README\.md$/.exec(path)?.[1];
  if (pkg === undefined || pkg === CORE) return [EXAMPLE];
  const dir = `packages/${pkg}/tests/readme`;
  return existsSync(`${root}${dir}`)
    ? readdirSync(`${root}${dir}`)
        .filter((f) => f.endsWith('.ts'))
        .map((f) => `${dir}/${f}`)
    : [];
}

test('the published packages are the six of the workspace', () => {
  assert.deepEqual(packages, [
    'snodra-messaging',
    'snodra-messaging-kafka',
    'snodra-messaging-mongo',
    'snodra-messaging-observability',
    'snodra-messaging-rabbitmq',
    'snodra-messaging-sql',
  ]);
});

test('the repository README follows the library pattern', () => {
  const readme = read('README.md');
  const badges = header(
    'README.md',
    readme,
    'docs/assets/brand/svg/snodra-messaging.svg',
    160,
    'Snodra Messaging (TypeScript)',
  );
  const expected = [
    [`href="${REPOSITORY}/actions/workflows/ci.yml"`, `src="${REPOSITORY}/actions/workflows/ci.yml/badge.svg"`],
    ['href="https://www.npmjs.com/package/snodra-messaging"', 'src="https://img.shields.io/npm/v/snodra-messaging"'],
    ['src="https://img.shields.io/badge/Node.js-24+-'],
    ['href="https://snodra.damoreira.com/docs/messaging/typescript/"'],
    ['href="LICENSE"'],
  ];
  assert.equal(badges.length, expected.length, `the README's badges: ${badges.join('\n')}`);
  badges.forEach((badge, i) => {
    for (const needle of expected[i]) assert.ok(badge.includes(needle), `badge ${i + 1} is ${badge}, want ${needle}`);
  });
  assert.deepEqual(sections(readme), REPOSITORY_SECTIONS, "the README's sections");
  assert.ok(section(readme, 'Contributing').startsWith(CONTRIBUTING), 'Contributing does not open with its sentence');
  const license = `## License\n\n[Apache-2.0](LICENSE) ${COPYRIGHT}`;
  assert.ok(readme.trimEnd().endsWith(license), `the README does not end with ${license}`);
  const what = section(readme, 'What it is');
  assert.ok(
    what.includes('https://snodra.damoreira.com/docs/library-authors/feature-levels/'),
    'What it is does not link the feature-levels page',
  );
  assert.ok(readme.includes('https://snodra.damoreira.com/docs/messaging/typescript/testing/'), 'no testing page link');
  assert.match(read('docs/assets/brand/svg/snodra-messaging.svg'), /<title>Snodra Messaging for TypeScript<\/title>/);
});

test('every published package has a README in the package pattern', () => {
  for (const pkg of packages) {
    const path = `packages/${pkg}/README.md`;
    assert.ok(existsSync(`${root}${path}`), `${pkg} has no README.md`);
    const readme = read(path);
    const badges = header(path, readme, MASCOT, 120, pkg);
    assert.equal(badges.length, 3, `${pkg}: the badges: ${badges.join('\n')}`);
    assert.ok(
      badges[0].includes(`href="https://www.npmjs.com/package/${pkg}"`) &&
        badges[0].includes(`src="https://img.shields.io/npm/v/${pkg}"`),
      `${pkg}: the first badge is not its npm version: ${badges[0]}`,
    );
    assert.ok(
      badges[1].includes('src="https://img.shields.io/badge/docs-snodra.damoreira.com'),
      `${pkg}: the second badge is not the docs: ${badges[1]}`,
    );
    assert.ok(badges[2].includes(`${REPOSITORY}/blob/main/LICENSE`), `${pkg}: the third badge is not the license`);
    assert.deepEqual(sections(readme), pkg === CORE ? CORE_SECTIONS : PACKAGE_SECTIONS, `${pkg}: the sections`);
    assert.ok(section(readme, 'Contributing').startsWith(CONTRIBUTING), `${pkg}: Contributing lacks its sentence`);
    const releases = section(readme, 'Releases');
    assert.ok(
      !releases.includes('\n') && releases.includes(`(${REPOSITORY}#releases)`),
      `${pkg}: Releases is not one line linking ${REPOSITORY}#releases: ${releases}`,
    );
    const license = `## License\n\n[Apache-2.0](${REPOSITORY}/blob/main/LICENSE) ${COPYRIGHT}`;
    assert.ok(readme.trimEnd().endsWith(license), `${pkg} does not end with ${license}`);
  }
});

test('README links are public, and absolute in a package README', () => {
  for (const path of readmes()) {
    // Links in the prose; code blocks and inline code name example hosts.
    const text = prose(read(path)).replace(/`[^`\n]*`/g, '');
    const links = [...text.matchAll(/https?:\/\/[^\s)>"'`]+/g)].map((m) => m[0].replace(/[.,;]+$/, ''));
    assert.ok(links.length > 0, `${path} has no links`);
    for (const link of links) {
      assert.ok(
        ALLOWED_PREFIXES.some((prefix) => link.startsWith(prefix)),
        `${path} links to ${link}`,
      );
    }
  }
  for (const pkg of packages) {
    const text = prose(read(`packages/${pkg}/README.md`));
    const relative = [...text.matchAll(/\]\(([^)]*)\)/g), ...text.matchAll(/(?:src|href)="([^"]*)"/g)]
      .map((m) => m[1])
      .filter((target) => !target.startsWith('https://'));
    assert.deepEqual(relative, [], `${pkg}'s README has relative links`);
  }
});

test("the repository README's relative links exist", () => {
  const text = prose(read('README.md'));
  const targets = [...text.matchAll(/\]\(([^)\s]*)\)/g), ...text.matchAll(/(?:src|href)="([^"]*)"/g)]
    .map((m) => m[1])
    .filter((t) => !/^(?:https?:|#|mailto:)/.test(t));
  assert.ok(targets.length > 0, 'the README has no relative link');
  for (const target of targets) {
    assert.ok(
      existsSync(`${root}${target.split('#')[0]}`),
      `the README links ${target}, which is not in the repository`,
    );
  }
});

test('every install line names one released version', () => {
  const versions = new Map();
  for (const path of readmes()) {
    const named = installs(path, read(path));
    assert.ok(named.length > 0, `${path} has no npm install line naming a version`);
    for (const { name, version } of named) {
      assert.ok(packages.includes(name), `${path}: ${name} is not a package this repository publishes`);
      if (!versions.has(version)) versions.set(version, path);
    }
    const installed = new Set(named.map((n) => n.name));
    const expected = path === 'README.md' ? packages : [path.split('/')[1]];
    for (const pkg of expected) assert.ok(installed.has(pkg), `${path} has no install line for ${pkg}`);
  }
  assert.equal(versions.size, 1, `the READMEs name different versions: ${[...versions.keys()].join(', ')}`);
});

test('every code fence names an allowed language', () => {
  for (const path of readmes()) {
    const found = blocks(read(path));
    assert.ok(found.length > 0, `${path} has no code block`);
    for (const { tag } of found) {
      assert.ok(
        FENCE_LANGUAGES.has(language(tag)),
        `${path} has a \`\`\`${tag} fence: name one of ${[...FENCE_LANGUAGES]}`,
      );
    }
  }
});

test('every TypeScript block is a compiled snippet', () => {
  for (const path of readmes()) {
    const from = sources(path);
    const known = new Set(from.flatMap((source) => snippets(source)).map((s) => s.trim()));
    const found = compiledBlocks(read(path));
    const minimum = path === 'README.md' || path === `packages/${CORE}/README.md` ? 3 : 1;
    assert.ok(found.length >= minimum, `${path} shows ${found.length} compiled blocks, fewer than ${minimum}`);
    for (const { body } of found) {
      assert.ok(known.has(body.trim()), `a TypeScript block of ${path} is not a snippet region of ${from}:\n${body}`);
    }
  }
});

// The kafka-compat result line of one leg, from the JUnit report of `node --test`:
// `kafka-compat <flavour> <image>: <passed>/<total> passed`, or `...: failed: <names>`. Printed to
// the log and appended to $GITHUB_STEP_SUMMARY. Exits non-zero when a test failed, when one was
// skipped (the suite has no expected skips: a skipped test is a check that did not run), when the
// report is missing, or when no test passed.

import { appendFileSync, existsSync, readFileSync } from 'node:fs';
import { brokerFlavour } from '../packages/snodra-messaging-kafka/tests/broker.mjs';

const [report] = process.argv.slice(2);
const { flavour, image } = brokerFlavour();
const head = `kafka-compat ${flavour} ${image}`;

const unescape = (text) =>
  text
    .replaceAll('&quot;', '"')
    .replaceAll('&apos;', "'")
    .replaceAll('&lt;', '<')
    .replaceAll('&gt;', '>')
    .replaceAll('&amp;', '&');

let line;
let ok = false;
if (!report || !existsSync(report)) {
  line = `${head}: failed: the tests did not run`;
} else {
  const xml = readFileSync(report, 'utf8');
  // A leaf test is a <testcase>; a test with subtests is a <testsuite> of them.
  // An attribute may hold an unescaped `>`, so the tag runs to the first `>` outside quotes.
  const cases = [...xml.matchAll(/<testcase\b((?:"[^"]*"|[^>"])*?)(\/>|>([\s\S]*?)<\/testcase>)/g)].map((match) => ({
    name: unescape(/\bname="([^"]*)"/.exec(match[1])?.[1] ?? '?'),
    body: match[3] ?? '',
  }));
  const failed = cases.filter((one) => /<failure\b|<error\b/.test(one.body)).map((one) => one.name);
  const skipped = cases.filter((one) => /<skipped\b/.test(one.body)).map((one) => one.name);
  const passed = cases.length - failed.length - skipped.length;
  const problems = [
    ...failed,
    ...skipped.map((name) => `${name} (skipped)`),
  ];
  if (problems.length > 0) {
    line = `${head}: failed: ${problems.join(', ')}`;
  } else if (passed === 0) {
    line = `${head}: failed: no test ran`;
  } else {
    line = `${head}: ${passed}/${cases.length} passed`;
    ok = true;
  }
}

console.log(line);
if (process.env.GITHUB_STEP_SUMMARY) appendFileSync(process.env.GITHUB_STEP_SUMMARY, `${line}\n`);
process.exit(ok ? 0 : 1);

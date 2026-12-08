// SPDX-License-Identifier: MPL-2.0

const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const test = require('node:test');
const { writeReport } = require('../../../dist-tools/perf/common/perf_report.js');

test('report retention keeps the latest Node reports and preserves other files', (t) => {
  const reportDir = fs.mkdtempSync(path.join(os.tmpdir(), 'node-report-retention-'));
  t.after(() => fs.rmSync(reportDir, { recursive: true, force: true }));

  const keep = 100;
  const own = Array.from({ length: keep + 1 }, (_, index) =>
    `perf_node_single_linux_20000101_${String(index).padStart(6, '0')}.txt`
  );
  const foreign = [
    'notes.txt',
    'perf_c_single_linux_20000101_000000.txt',
    'perf_python_single_linux_20000101_000000.txt'
  ];
  for (const name of [...own, ...foreign]) {
    fs.writeFileSync(path.join(reportDir, name), name);
  }

  const report = writeReport(reportDir, 'node', 'single', {}, [], []);
  assert.deepEqual(fs.readdirSync(reportDir).sort(), [
    ...own.slice(-(keep - 1)), path.basename(report), ...foreign
  ].sort());
});

const assert = require('node:assert/strict');
const path = require('node:path');
const test = require('node:test');
const { closeBrowser } = require('../support/bounded-cleanup');
const {
  chromiumEndpointExceptions,
  platformEndpointOutcome,
  streamEndpointCases
} = require('../support/stream-endpoint-cases');

const workspaceRoot = path.resolve(__dirname, '../..');
process.env.PLAYWRIGHT_BROWSERS_PATH ??= path.join(workspaceRoot, '.cache/ms-playwright');
const { chromium } = require('playwright');

test('the fixed endpoint outcomes are those of the Chromium URL', async (t) => {
  const browser = await chromium.launch({ headless: true });
  t.after(() => closeBrowser(browser));
  const page = await browser.newPage();
  const cases = streamEndpointCases.filter(
    ({ endpoint }) => !chromiumEndpointExceptions.has(endpoint)
  );
  const outcomes = await page.evaluate(
    `${JSON.stringify(cases.map(({ endpoint }) => endpoint))}.map(${platformEndpointOutcome})`
  );
  const differences = cases
    .map(({ endpoint, outcome }, index) => ({ endpoint, outcome, actual: outcomes[index] }))
    .filter(({ outcome, actual }) => outcome !== actual);
  assert.deepEqual(differences, []);
});

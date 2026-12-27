'use strict';

const assert = require('node:assert/strict');
const path = require('node:path');
const test = require('node:test');
const { readSourceText } = require('./helpers/source-text');

const wrapper = readSourceText(
  path.resolve(__dirname, '../../cross-language/run_cross_language_smoke.sh')
);
const smoke = readSourceText(path.resolve(__dirname, '../../cross-language/node_dotnet_smoke.js'));

test('cross-language wrapper prebuilds the TestHost and uses no-build execution', () => {
  assert.match(wrapper, /dotnet build .*Zlink\.Framework\.TestHost\.csproj/);
  assert.match(wrapper, /--framework net8\.0/);
  assert.match(
    wrapper,
    /ZLINK_DOTNET_TESTHOST_NO_BUILD=1 node cross-language\/node_dotnet_smoke\.js/
  );
});

test('cross-language Etcd rows restore their own .NET test project', () => {
  const functionStart = smoke.indexOf('async function runDotnetEtcdProviderTest(');
  const functionEnd = smoke.indexOf('\n}\n', functionStart);
  assert.notEqual(functionStart, -1);
  assert.notEqual(functionEnd, -1);

  const etcdTestRunner = smoke.slice(functionStart, functionEnd);
  assert.match(etcdTestRunner, /'test',[\s\S]*dotnetEtcdTestsProject/);
  assert.match(smoke, /EtcdProviderSmokeTests\.Dotnet_Opaque_Store_Round_Trip/);
  assert.match(etcdTestRunner, /ZLINK_ETCD_TEST_ENDPOINT: etcdEndpoint/);
  assert.match(etcdTestRunner, /ZLINK_ETCD_TEST_NAMESPACE: namespace/);
  assert.doesNotMatch(etcdTestRunner, /--no-restore/);
});

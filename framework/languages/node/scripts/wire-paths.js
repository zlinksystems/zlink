'use strict';

// zlink-wire(framework/runtime/wire, scripts/wire/fetch-wire.sh 로 가져온다)의 경로를 계산하는 유일한 곳.
// 이 파일의 위치(scripts/, 또는 tsc가 build/ 아래로 내보낸 사본)에서 위로 올라가며
// runtime/wire/golden 이 있는 폴더를 찾는다.
const fs = require('node:fs');
const path = require('node:path');

function findWireDirectory() {
  for (let directory = __dirname; ; directory = path.dirname(directory)) {
    const candidate = path.join(directory, 'runtime', 'wire');
    if (fs.existsSync(path.join(candidate, 'golden'))) {
      return candidate;
    }
    if (path.dirname(directory) === directory) {
      throw new Error('framework/runtime/wire not found; run bash scripts/wire/fetch-wire.sh');
    }
  }
}

const wireDirectory = findWireDirectory();

module.exports = {
  wireDirectory,
  goldenPath: (name) => path.join(wireDirectory, 'golden', name),
  generatedPath: (name) => path.join(wireDirectory, 'generated', name),
  schemaPath: (name) => path.join(wireDirectory, 'schema', name)
};

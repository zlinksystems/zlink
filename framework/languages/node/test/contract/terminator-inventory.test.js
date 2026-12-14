const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const test = require('node:test');
const ts = require('typescript');

const repoRoot = path.resolve(__dirname, '../../../../..');
const manifestPath = 'framework/doc/contract-inventory/terminators.json';
const specPath =
  'framework/doc/framework/common/spec/server/01-execution/01-submit-and-completion.ko.md';
const workspace = path.resolve(__dirname, '../..');
const tsconfigPath = path.join(workspace, 'tsconfig.base.json');
const callTypeFilter = {
  namePrefix: 'ZLink',
  nameSuffix: 'Call',
  description:
    '@zlink-systems/framework의 package exports가 공개하는 named type, anonymous type literal, export 값 객체의 export 이름에 적용한다.'
};
const emptyTerminatorTypes = new Set([
  // Actor joins submit deferred work through defer().
  'ZLinkActorJoinCall',
  'ZLinkActorJoinEntrySpotCall',
  'ZLinkActorJoinSpotCall',
  // Relocation readiness is deferred through the Spot turn.
  'ZLinkSpotRelocationReadyCall'
]);

const manifest = readJson(path.join(repoRoot, manifestPath));
const nodeInventory = manifest.languages['Node.js'];
const packageFilters = {
  httpClient: { packages: ['http-client'], namePrefix: 'ZLink', nameSuffix: 'RequestBuilder' },
  streamConnector: { packages: ['stream-connector'], namePrefix: 'ZlinkStream', nameSuffix: 'Call' },
  nestjs: { packages: ['nestjs'], namePrefix: 'ZLink', nameSuffix: 'RequestBuilder' },
  extensions: {
    packages: [
      'framework-codec-msgpack',
      'framework-codec-protobuf',
      'framework-locations-etcd',
      'framework-locations-postgresql',
      'framework-locations-redis',
      'stream-wire'
    ],
    namePrefix: 'ZLink',
    nameSuffix: 'Call'
  }
};
const publishedDists = Object.values(packageFilters)
  .flatMap((filter) => filter.packages)
  .concat('framework')
  .map((name) => path.resolve(workspace, 'packages', name, 'dist') + path.sep);
const connectorEmptyTypes = new Set(['ZlinkStreamExpectNoneCall', 'ZlinkStreamSequenceCall']);
const alternateCallbackNames = { ZlinkStreamRequestCall: ['submitCallback'] };
const kinds = ['async', 'blocking', 'yield'];

test('Node.js manifest terminator names and intentional absences match §16', () => {
  const lines = fs.readFileSync(path.join(repoRoot, specPath), 'utf8').split(/\r?\n/);
  const heading = lines.findIndex((line) => line.startsWith('## 16. '));
  assert.notEqual(heading, -1, 'Missing §16 heading');
  const nextHeading = lines.findIndex((line, index) => index > heading && line.startsWith('## '));
  const section = lines.slice(heading + 1, nextHeading === -1 ? lines.length : nextHeading);
  const tableStart = section.findIndex((line) => line.startsWith('| 언어 |'));
  assert.notEqual(tableStart, -1, 'Missing §16 language table');
  const table = [];
  for (const line of section.slice(tableStart)) {
    if (!line.startsWith('|')) break;
    assert.ok(line.endsWith('|'), `Invalid §16 row: ${line}`);
    table.push(
      line
        .split('|')
        .slice(1, -1)
        .map((cell) => cell.trim())
    );
  }
  const header = [
    '언어',
    '일반 비동기 완료',
    '동기 blocking',
    'Spot turn 반납',
    '언어별 interface owner'
  ];
  assert.deepEqual(table[0], header, '§16 language table header');
  assert.equal(table[1]?.length, header.length, '§16 language table separator width');
  assert.ok(
    table[1].every((cell) => /^:?-{3,}:?$/.test(cell)),
    '§16 language table separator'
  );
  const rows = new Map();
  for (const row of table.slice(2)) {
    assert.equal(row.length, header.length, `Invalid §16 row for ${row[0]}`);
    assert.ok(!rows.has(row[0]), `Duplicate §16 language: ${row[0]}`);
    rows.set(row[0], row);
  }
  const nodeRow = rows.get('Node.js');
  assert.ok(nodeRow, 'Missing §16 language: Node.js');
  assert.deepEqual(Object.keys(nodeInventory.terminators).sort(), [...kinds].sort());
  const absentKinds = [];
  for (const [index, kind] of kinds.entries()) {
    const cell = nodeRow[index + 1];
    let name = null;
    if (kind === 'blocking' && cell === '**제공하지 않는다(§4.1)**') {
      absentKinds.push(kind);
    } else {
      const matches = [...cell.matchAll(/`([A-Za-z_][A-Za-z0-9_]*)\([^`]*\)`/g)];
      assert.equal(matches.length, 1, `Invalid §16 Node.js ${kind} cell: ${cell}`);
      name = matches[0][1];
    }
    assert.equal(nodeInventory.terminators[kind], name, `§16 Node.js ${kind}`);
  }

  const absences = nodeInventory.intentionalAbsences;
  assert.deepEqual(
    absences.map(({ kind }) => kind).sort(),
    absentKinds,
    'Node.js intentional absences'
  );
  for (const { kind, source } of absences) {
    const [file, range] = source.split(':');
    const label = `Node.js ${kind} absence source: ${source}`;
    assert.equal(file, specPath, label);
    assert.match(range ?? '', /^[1-9]\d*-[1-9]\d*$/, label);
    const [start, end] = range.split('-').map(Number);
    assert.ok(start <= end && end <= lines.length, label);
    assert.match(lines[start - 1], /^### 4\.1 /, label);
  }
});

test('Node.js published packages match the scanned inventory', () => {
  const packages = path.join(workspace, 'packages');
  const published = fs.readdirSync(packages)
    .filter((directory) => fs.existsSync(path.join(packages, directory, 'package.json')))
    .filter((directory) => readJson(path.join(packages, directory, 'package.json')).private !== true)
    .sort();
  const scanned = ['framework', ...Object.values(packageFilters).flatMap((filter) => filter.packages)].sort();
  assert.deepEqual(nodeInventory.publishedPackages, scanned, 'Node.js manifest package list differs from scan');
  assert.deepEqual(scanned, published, 'Node.js published package list differs from scan');
});

test('Node.js public call types and terminators match the manifest', () => {
  assertSurface('framework', nodeInventory, callTypeFilter, emptyTerminatorTypes, {});
});

for (const [key, filter] of Object.entries(packageFilters)) {
  for (const directory of filter.packages) {
    test(`Node.js ${directory} public call types and terminators match the manifest`, () => {
      const inventory = manifest.packages[key].languages['Node.js'];
      assertSurface(
        directory, inventory, filter,
        key === 'streamConnector' ? connectorEmptyTypes : new Set(),
        key === 'streamConnector' ? alternateCallbackNames : {},
        key === 'extensions'
      );
    });
  }
}

function assertSurface(directory, inventory, filter, emptyTypes, alternateCallbacks, allowEmpty = false) {
  assert.deepEqual(inventory.callTypeFilter, filter, `${directory} call type filter`);
  assert.ok(Array.isArray(inventory.callTypes), `${directory} callTypes must be an array`);
  const callbacks = {};
  const expected = new Map();
  const emptyRows = new Set();
  const sectionNames = new Set(
    Object.values(nodeInventory.terminators).filter((name) => name !== null)
  );
  for (const row of inventory.callTypes) {
    assert.ok(!expected.has(row.type), `Duplicate manifest call type: ${row.type}`);
    const terminators = methodNames(row.terminators, row.type, 'terminators');
    const otherMethods = methodNames(row.otherMethods ?? [], row.type, 'otherMethods');
    const callbackMethods = methodNames(row.callbackTerminators ?? [], row.type, 'callbackTerminators');
    const alternate = [...callbackMethods].filter((name) => !sectionNames.has(name)).sort();
    if (alternate.length) callbacks[row.type] = alternate;
    assert.ok(
      [...otherMethods].every((name) => !callbackMethods.has(name)),
      `${row.type}: otherMethods overlap callbackTerminators`
    );
    for (const name of terminators) {
      assert.ok(
        sectionNames.has(name),
        `${row.type}.${name}: manifest terminator is absent from §16`
      );
    }
    for (const name of otherMethods) {
      assert.ok(
        !sectionNames.has(name),
        `${row.type}.${name}: §16 terminator is listed as another method`
      );
    }
    if (terminators.size === 0) emptyRows.add(row.type);
    expected.set(row.type, { methods: new Set([...terminators, ...otherMethods]), callbacks: callbackMethods,
      overloadCounts: row.overloadCounts ?? {} });
  }
  assert.deepEqual(emptyRows, emptyTypes, `${directory} call types with empty terminators`);
  assert.deepEqual(callbacks, alternateCallbacks, `${directory} callback names outside §16`);

  const callTypes = new Map();
  const differences = [];
  for (const [name, { instance, statics }] of publicTypes(directory, sectionNames)) {
    for (const method of statics.keys()) {
      if (sectionNames.has(method)) differences.push(`${name}.${method}: unexpected static §16 method`);
    }
    if (!name.startsWith(filter.namePrefix) || !name.endsWith(filter.nameSuffix)) {
      for (const method of instance.keys()) {
        if (sectionNames.has(method)) differences.push(`${name}.${method}: §16 method is outside the call type filter`);
      }
      continue;
    }
    const methods = new Set();
    const actualCallbacks = new Set();
    const overloadCounts = {};
    for (const [method, signatures] of instance) {
      for (const signature of signatures.keys()) {
        if (signature === 'callback') actualCallbacks.add(method);
        else if (signature !== 'fluent') methods.add(method);
        else if (sectionNames.has(method)) {
          differences.push(`${name}.${method}: §16 terminator returns a call builder`);
        }
      }
      if (sectionNames.has(method) || actualCallbacks.has(method)) {
        const regular = signatures.get('terminal') ?? 0;
        const callback = signatures.get('callback') ?? 0;
        if (regular > 1 || callback > 1) overloadCounts[method] = { regular, callback };
      }
    }
    callTypes.set(name, { methods, callbacks: actualCallbacks, overloadCounts });
  }

  if (!allowEmpty) {
    assert.ok(callTypes.size > 0 || expected.size > 0, `${directory} public call inventory is empty`);
  }
  for (const [name, actual] of callTypes) {
    const recorded = expected.get(name);
    if (!recorded) {
      differences.push(`${name}: public call type is missing from ${manifestPath}`);
      continue;
    }
    for (const method of new Set([...Object.keys(recorded.overloadCounts), ...Object.keys(actual.overloadCounts)])) {
      const expectedCount = recorded.overloadCounts[method];
      const actualCount = actual.overloadCounts[method];
      if (expectedCount?.regular !== actualCount?.regular ||
          expectedCount?.callback !== actualCount?.callback) {
        differences.push(`${name}.${method}: overload counts public ${JSON.stringify(actualCount)}, manifest ${JSON.stringify(expectedCount)}`);
      }
    }
    for (const field of ['methods', 'callbacks']) {
      for (const method of recorded[field]) {
        if (!actual[field].has(method))
          differences.push(`${name}.${method}: manifest ${field} entry is missing from the public call type`);
      }
      for (const method of actual[field]) {
        if (!recorded[field].has(method))
          differences.push(`${name}.${method}: public ${field} entry is missing from the manifest`);
      }
    }
  }
  for (const name of expected.keys()) {
    if (!callTypes.has(name))
      differences.push(`${name}: manifest call type is missing from the public API`);
  }
  assert.ok(differences.length === 0, differences.sort().join('\n'));
}

function readJson(file) {
  return JSON.parse(fs.readFileSync(file, 'utf8'));
}

function methodNames(values, type, field) {
  assert.ok(Array.isArray(values), `${type}.${field} must be an array`);
  const names = new Set();
  for (const name of values) {
    assert.ok(typeof name === 'string' && name.trim(), `${type}.${field}: invalid method name`);
    assert.ok(!names.has(name), `${type}.${field}: duplicate method ${name}`);
    names.add(name);
  }
  return names;
}

function publicTypes(directory, sectionNames) {
  const packageRoot = path.join(workspace, 'packages', directory);
  const { name, exports } = readJson(path.join(packageRoot, 'package.json'));
  assert.ok(exports['.'], `Missing ${name} root export`);
  const entries = Object.values(exports).map(({ types }) => {
    assert.ok(types?.endsWith('.d.ts'), `Expected a .d.ts types condition on the ${name} export`);
    return path.resolve(packageRoot, types);
  });
  const config = ts.readConfigFile(tsconfigPath, ts.sys.readFile);
  assert.equal(config.error, undefined, `Cannot read ${tsconfigPath}`);
  const parsed = ts.parseJsonConfigFileContent(config.config, ts.sys, path.dirname(tsconfigPath));
  assert.deepEqual(parsed.errors, [], `Invalid ${tsconfigPath}`);
  // Resolve workspace imports against their built exports, including the separately packed HTTP client.
  const paths = { ...parsed.options.paths };
  for (const sibling of fs.readdirSync(path.join(workspace, 'packages'))) {
    const root = path.join(workspace, 'packages', sibling);
    const packageFile = path.join(root, 'package.json');
    if (!fs.existsSync(packageFile)) continue;
    const siblingPackage = readJson(packageFile);
    for (const [subpath, { types }] of Object.entries(siblingPackage.exports)) {
      const specifier = siblingPackage.name + subpath.slice(1);
      assert.ok(types?.endsWith('.d.ts'), `Expected a .d.ts types condition for ${specifier}`);
      paths[specifier] = [path.resolve(root, types)];
    }
  }
  const program = ts.createProgram(entries, {
    ...parsed.options,
    paths,
    target: ts.ScriptTarget.ES2022,
    module: ts.ModuleKind.Node16,
    moduleResolution: ts.ModuleResolutionKind.Node16,
    types: ['node'],
    skipLibCheck: false
  });
  const checker = program.getTypeChecker();
  const surface = new Map();
  const typeFlags = ts.SymbolFlags.Interface | ts.SymbolFlags.Class | ts.SymbolFlags.TypeAlias;
  const packageDist = path.join(packageRoot, 'dist') + path.sep;
  const pending = [];
  const visited = new Set();
  const enqueue = (type) => { if (type) pending.push(type); };
  for (const entry of entries)
    assert.ok(program.getSourceFile(entry), `Missing ${entry}; run npm run build first`);
  for (const source of program.getSourceFiles().filter((file) =>
    path.resolve(file.fileName).startsWith(packageDist)
  )) {
    for (const diagnostic of program.getSemanticDiagnostics(source)) {
      const location = diagnostic.file && diagnostic.start !== undefined
        ? `${diagnostic.file.fileName}:${diagnostic.file.getLineAndCharacterOfPosition(diagnostic.start).line + 1}`
        : source.fileName;
      assert.fail(`${name} dist declaration diagnostic at ${location}: ${ts.flattenDiagnosticMessageText(diagnostic.messageText, '\n')}`);
    }
  }
  for (const entry of entries) {
    const source = program.getSourceFile(entry);
    const module = checker.getSymbolAtLocation(source);
    assert.ok(module, `${entry} is not a declaration module`);
    for (const exported of checker.getExportsOfModule(module)) {
      const symbol =
        exported.flags & ts.SymbolFlags.Alias ? checker.getAliasedSymbol(exported) : exported;
      const type = symbol.flags & typeFlags
        ? checker.getDeclaredTypeOfSymbol(symbol)
        : checker.getTypeOfSymbol(symbol);
      assert.ok(
        !sectionNames.has(exported.name) || type.getCallSignatures().length === 0,
        `${name}: exported function ${exported.name} exposes a §16 name outside the call type filter`
      );
      enqueue({ type, exportName: exported.name });
    }
  }
  while (pending.length) {
    const item = pending.pop();
    const type = item.type;
    if (type.isUnionOrIntersection()) {
      for (const constituent of type.types) enqueue({ type: constituent });
    }
    for (const argument of type.typeArguments ?? type.aliasTypeArguments ?? []) enqueue({ type: argument });
    const symbol = type.aliasSymbol ?? type.getSymbol?.();
    const declaration = symbol?.getDeclarations()?.find((node) =>
      path.resolve(node.getSourceFile().fileName).startsWith(packageDist)
    );
    if (!declaration && !item.exportName) {
      const publishedDeclaration = symbol?.getDeclarations()?.some((node) =>
        publishedDists.some((dist) => path.resolve(node.getSourceFile().fileName).startsWith(dist))
      );
      assert.ok(!symbol?.name.startsWith('ZLink') || publishedDeclaration,
        `${name}: return type ${symbol?.name} is outside scanned package dists`);
      continue;
    }
    const key = `${declaration?.getSourceFile().fileName ?? item.exportName}:${declaration?.pos ?? ''}:${checker.typeToString(type)}:${item.exportName ?? ''}`;
    if (visited.has(key)) continue;
    visited.add(key);
    {
      const name = item.exportName ?? symbol?.name;
      if (!name) continue;
      const { instance, statics } = surface.get(name) ?? { instance: new Map(), statics: new Map() };
      collectMethods(checker, type, type, instance);
      if (symbol?.flags & ts.SymbolFlags.Class) {
        const staticType = checker.getTypeOfSymbol(symbol);
        collectMethods(checker, staticType, type, statics);
        for (const member of checker.getPropertiesOfType(staticType)) {
          const declarations = member.getDeclarations() ?? [];
          const inaccessible = ts.ModifierFlags.Private | ts.ModifierFlags.Protected;
          if (declarations.some((node) => ts.getCombinedModifierFlags(node) & inaccessible)) continue;
          const memberType = checker.getTypeOfSymbol(member);
          enqueue({ type: memberType });
          for (const signature of memberType.getCallSignatures()) {
            enqueue({ type: checker.getReturnTypeOfSignature(signature) });
            for (const parameter of signature.getParameters()) enqueue({ type: checker.getTypeOfSymbol(parameter) });
          }
        }
      }
      surface.set(name, { instance, statics });
    }
    for (const member of checker.getPropertiesOfType(type)) {
      const declarations = member.getDeclarations() ?? [];
      const inaccessible = ts.ModifierFlags.Private | ts.ModifierFlags.Protected;
      if (declarations.some((node) => ts.getCombinedModifierFlags(node) & inaccessible)) continue;
      const memberType = checker.getTypeOfSymbol(member);
      enqueue({ type: memberType });
      for (const signature of memberType.getCallSignatures()) {
        enqueue({ type: checker.getReturnTypeOfSignature(signature) });
        for (const parameter of signature.getParameters()) enqueue({ type: checker.getTypeOfSymbol(parameter) });
      }
    }
    for (const signature of [...type.getCallSignatures(), ...type.getConstructSignatures()]) {
      enqueue({ type: checker.getReturnTypeOfSignature(signature) });
      for (const parameter of signature.getParameters()) enqueue({ type: checker.getTypeOfSymbol(parameter) });
    }
  }
  return surface;
}

function collectMethods(checker, memberType, callType, methods) {
  for (const member of checker.getPropertiesOfType(memberType)) {
    if (member.name.startsWith('#')) continue;
    const declarations = member.getDeclarations() ?? [];
    const inaccessible = ts.ModifierFlags.Private | ts.ModifierFlags.Protected;
    if (
      declarations.some((declaration) => ts.getCombinedModifierFlags(declaration) & inaccessible)
    ) {
      continue;
    }
    const signatures = checker.getTypeOfSymbol(member).getCallSignatures();
    if (signatures.length === 0) continue;
    const outcomes = methods.get(member.name) ?? new Map();
    const counts = new Map();
    for (const signature of signatures) {
      const returnType = checker.getReturnTypeOfSignature(signature);
      const declaringNode = signature.getDeclaration()?.parent;
      const declaringType = declaringNode && checker.getTypeAtLocation(declaringNode);
      const returnOwner = returnType.target ?? returnType;
      // The open join interface expresses its fluent return as TSelf.
      const joinSelf =
        declaringType?.symbol?.name === 'ZLinkActorJoinCall' &&
        returnType === declaringType.typeParameters?.[0];
      const returnsBuilder =
        returnOwner === (callType.target ?? callType) ||
          returnOwner === declaringType ||
          checker.typeToString(returnType) === 'this' ||
          joinSelf;
      const callback =
        (returnType.flags & ts.TypeFlags.Void) !== 0 &&
        signature.getParameters().some((parameter) =>
          checker.getTypeOfSymbol(parameter).getCallSignatures().length > 0
        );
      const kind = returnsBuilder ? 'fluent' : callback ? 'callback' : 'terminal';
      counts.set(kind, (counts.get(kind) ?? 0) + 1);
    }
    // A generic type may be reached again with different type arguments.
    for (const [kind, count] of counts) {
      outcomes.set(kind, Math.max(count, outcomes.get(kind) ?? 0));
    }
    methods.set(member.name, outcomes);
  }
}

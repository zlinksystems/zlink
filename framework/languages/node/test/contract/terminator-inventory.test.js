const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const test = require('node:test');
const ts = require('typescript');

const repoRoot = path.resolve(__dirname, '../../../../..');
const manifestPath = 'framework/doc/contract-inventory/terminators.json';
const specPath =
  'framework/doc/framework/common/spec/server/01-execution/01-submit-and-completion.ko.md';
const frameworkPackage = path.resolve(__dirname, '../../packages/framework');
const frameworkTsconfigPath = path.resolve(frameworkPackage, '../../tsconfig.base.json');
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

const nodeInventory = readJson(path.join(repoRoot, manifestPath)).languages['Node.js'];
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

test('Node.js public call types and terminators match the manifest', () => {
  assert.deepEqual(nodeInventory.callTypeFilter, callTypeFilter, 'Node.js call type filter');
  assert.ok(Array.isArray(nodeInventory.callTypes), 'Node.js callTypes must be an array');
  const expected = new Map();
  const emptyRows = new Set();
  const sectionNames = new Set(
    Object.values(nodeInventory.terminators).filter((name) => name !== null)
  );
  for (const row of nodeInventory.callTypes) {
    assert.ok(!expected.has(row.type), `Duplicate manifest call type: ${row.type}`);
    const terminators = methodNames(row.terminators, row.type, 'terminators');
    const otherMethods = methodNames(row.otherMethods ?? [], row.type, 'otherMethods');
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
    expected.set(row.type, new Set([...terminators, ...otherMethods]));
  }
  assert.deepEqual(emptyRows, emptyTerminatorTypes, 'Node.js call types with empty terminators');

  const callTypes = new Map();
  const outsideFilter = new Set();
  const differences = [];
  for (const [name, { instance, statics }] of publicTypes()) {
    if (!name.startsWith(callTypeFilter.namePrefix) || !name.endsWith(callTypeFilter.nameSuffix)) {
      for (const method of instance.keys()) {
        if (sectionNames.has(method)) outsideFilter.add(`${name}.${method}`);
      }
      for (const method of statics.keys()) {
        if (sectionNames.has(method)) outsideFilter.add(`${name}.${method} (static)`);
      }
      continue;
    }
    const methods = new Set();
    for (const [method, signatures] of instance) {
      for (const returnsBuilder of signatures) {
        if (!returnsBuilder) methods.add(method);
        else if (sectionNames.has(method)) {
          differences.push(`${name}.${method}: §16 terminator returns a call builder`);
        }
      }
    }
    callTypes.set(name, methods);
  }

  assert.ok(callTypes.size > 0 || expected.size > 0, 'Node.js public call inventory is empty');
  for (const name of outsideFilter)
    differences.push(`${name}: §16 method is outside the call type filter`);
  for (const [name, actualMethods] of callTypes) {
    const expectedMethods = expected.get(name);
    if (!expectedMethods) {
      differences.push(`${name}: public call type is missing from ${manifestPath}`);
      continue;
    }
    for (const method of expectedMethods) {
      if (!actualMethods.has(method))
        differences.push(`${name}.${method}: manifest method is missing from the public call type`);
    }
    for (const method of actualMethods) {
      if (!expectedMethods.has(method))
        differences.push(
          `${name}.${method}: unexpected public call method is absent from the manifest`
        );
    }
  }
  for (const name of expected.keys()) {
    if (!callTypes.has(name))
      differences.push(`${name}: manifest call type is missing from the public API`);
  }
  assert.ok(differences.length === 0, differences.sort().join('\n'));
});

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

function publicTypes() {
  const { exports } = readJson(path.join(frameworkPackage, 'package.json'));
  assert.ok(exports['.'], 'Missing @zlink-systems/framework root export');
  const entries = Object.values(exports).map(({ types }) => {
    assert.ok(types?.endsWith('.d.ts'), 'Expected a .d.ts types condition on the framework export');
    return path.resolve(frameworkPackage, types);
  });
  const config = ts.readConfigFile(frameworkTsconfigPath, ts.sys.readFile);
  assert.equal(config.error, undefined, `Cannot read ${frameworkTsconfigPath}`);
  const parsed = ts.parseJsonConfigFileContent(config.config, ts.sys, path.dirname(frameworkTsconfigPath));
  assert.deepEqual(parsed.errors, [], `Invalid ${frameworkTsconfigPath}`);
  const program = ts.createProgram(entries, {
    ...parsed.options,
    target: ts.ScriptTarget.ES2022,
    module: ts.ModuleKind.Node16,
    moduleResolution: ts.ModuleResolutionKind.Node16,
    types: ['node'],
    skipLibCheck: false
  });
  const checker = program.getTypeChecker();
  const surface = new Map();
  const typeFlags = ts.SymbolFlags.Interface | ts.SymbolFlags.Class | ts.SymbolFlags.TypeAlias;
  const frameworkDist = path.resolve(frameworkPackage, 'dist') + path.sep;
  const pending = [];
  const visited = new Set();
  const enqueue = (type) => { if (type) pending.push(type); };
  for (const entry of entries)
    assert.ok(program.getSourceFile(entry), `Missing ${entry}; run npm run build first`);
  for (const source of program.getSourceFiles().filter((file) =>
    path.resolve(file.fileName).startsWith(frameworkDist)
  )) {
    for (const diagnostic of program.getSemanticDiagnostics(source)) {
      const location = diagnostic.file && diagnostic.start !== undefined
        ? `${diagnostic.file.fileName}:${diagnostic.file.getLineAndCharacterOfPosition(diagnostic.start).line + 1}`
        : source.fileName;
      assert.fail(`Framework dist declaration diagnostic at ${location}: ${ts.flattenDiagnosticMessageText(diagnostic.messageText, '\n')}`);
    }
  }
  for (const entry of entries) {
    const source = program.getSourceFile(entry);
    const module = checker.getSymbolAtLocation(source);
    assert.ok(module, `${entry} is not a declaration module`);
    for (const exported of checker.getExportsOfModule(module)) {
      const symbol =
        exported.flags & ts.SymbolFlags.Alias ? checker.getAliasedSymbol(exported) : exported;
      enqueue({
        type: symbol.flags & typeFlags
          ? checker.getDeclaredTypeOfSymbol(symbol)
          : checker.getTypeOfSymbol(symbol),
        exportName: exported.name
      });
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
      path.resolve(node.getSourceFile().fileName).startsWith(frameworkDist)
    );
    if (!declaration && !item.exportName) continue;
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
    const returnsBuilder = methods.get(member.name) ?? new Set();
    for (const signature of signatures) {
      const returnType = checker.getReturnTypeOfSignature(signature);
      const declaringNode = signature.getDeclaration()?.parent;
      const declaringType = declaringNode && checker.getTypeAtLocation(declaringNode);
      const returnOwner = returnType.target ?? returnType;
      // The open join interface expresses its fluent return as TSelf.
      const joinSelf =
        declaringType?.symbol?.name === 'ZLinkActorJoinCall' &&
        returnType === declaringType.typeParameters?.[0];
      returnsBuilder.add(
        returnOwner === (callType.target ?? callType) ||
          returnOwner === declaringType ||
          checker.typeToString(returnType) === 'this' ||
          joinSelf
      );
    }
    methods.set(member.name, returnsBuilder);
  }
}

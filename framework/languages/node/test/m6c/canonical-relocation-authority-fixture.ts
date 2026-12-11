import path from 'node:path';

export const CanonicalRelocationAuthorityFixture: typeof import('../contract/fixtures/canonical-relocation-authority').CanonicalRelocationAuthorityFixture =
  require(
    path.resolve(process.cwd(), 'test/contract/fixtures/canonical-relocation-authority')
  ).CanonicalRelocationAuthorityFixture;

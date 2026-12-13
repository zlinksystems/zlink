import { resolve } from 'node:path';
import type { ZLinkFrameworkErrorKind } from '../../packages/framework/src/contracts/Errors/ZLinkFrameworkException';
import { wireDirectory } from '../../scripts/wire-paths';

export const frameworkErrorMappingFixture = require(
  resolve(
    wireDirectory,
    '../../languages/node/test/contract/helpers/framework-error-mapping-fixture'
  )
) as {
  send: {
    kind: keyof typeof ZLinkFrameworkErrorKind;
    terminalResult: number;
    failureCode: number;
    codeOnlyFailureCode?: number;
  }[];
};

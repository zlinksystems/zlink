import type { ZLinkFrameworkErrorKind } from '../../packages/framework/src/contracts/Errors/ZLinkFrameworkException';

import fixture = require('../contract/helpers/framework-error-mapping-fixture');

export const frameworkErrorMappingFixture = fixture as {
  send: {
    kind: keyof typeof ZLinkFrameworkErrorKind;
    terminalResult: number;
    failureCode: number;
    codeOnlyFailureCode?: number;
  }[];
};

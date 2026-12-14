import { createRequire } from 'node:module';
import path from 'node:path';

const requireFramework = createRequire(__filename);
const frameworkEntry = requireFramework.resolve('@zlink-systems/framework');
export const framework = requireFramework(
  path.join(path.dirname(frameworkEntry), 'internal')
) as typeof import('../../framework/src/internal');

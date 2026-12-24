import { AppRegistry } from 'react-native';
import { name } from './app.json';

AppRegistry.registerComponent(name, () => () => null);

function report(result) {
  console.log(`ZLINK_REACT_NATIVE_RESULT ${JSON.stringify(result)}`);
}

let scenario;
try {
  // Loaded here so that a package that fails at import is reported like any other failure.
  scenario = require('./scenario');
} catch (error) {
  report({ ok: false, step: 'import', error: String(error) });
}
scenario?.run().then(report);

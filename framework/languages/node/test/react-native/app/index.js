import { AppRegistry } from 'react-native';
import { name } from './app.json';
import { run } from './scenario';

AppRegistry.registerComponent(name, () => () => null);

run().then((result) => {
  console.log(`ZLINK_REACT_NATIVE_RESULT ${JSON.stringify(result)}`);
});

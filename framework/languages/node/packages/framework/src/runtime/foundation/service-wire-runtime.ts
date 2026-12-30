import { util as protobuf } from 'protobufjs/minimal';

export { Reader, Writer } from 'protobufjs/minimal';

// The generated decoder assigns the field before selecting its oneof. If it is
// the only own field, there is no earlier alternative for protobufjs to clear.
function oneOfSetter(fields: string[]) {
  const clearAlternatives = protobuf.oneOfSetter(fields);
  // Small unions cost less to clear than to inspect.
  if (fields.length < 8) return clearAlternatives;
  return function (this: object, selected: string | undefined): void {
    const keys = Object.keys(this);
    if (keys.length === 1 && keys[0] === selected) return;
    clearAlternatives.call(this, selected);
  };
}

// Only the generated service codec uses this runtime. Other schemas share protobufjs.
export const util = Object.create(protobuf, { oneOfSetter: { value: oneOfSetter } });

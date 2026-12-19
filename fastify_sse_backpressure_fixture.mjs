import { ServerResponse } from 'node:http';

const tracked = new WeakSet();
const write = ServerResponse.prototype.write;
const end = ServerResponse.prototype.end;

ServerResponse.prototype.write = function (chunk, ...args) {
  const result = write.call(this, chunk, ...args);
  if (typeof chunk === 'string' && chunk.includes('"token"') && !tracked.has(this)) {
    tracked.add(this);
    process.stdout.write('TEST_BACKPRESSURE\n');
    if (process.env.TEST_DRAIN === '1') {
      setImmediate(() => this.emit('drain'));
    }
    return false;
  }
  return result;
};

ServerResponse.prototype.end = function (...args) {
  if (tracked.has(this)) process.stdout.write('TEST_HANDLER_FINISHED\n');
  return end.apply(this, args);
};

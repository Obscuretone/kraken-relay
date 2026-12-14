import { kraken } from './protobuf-schema.generated.mjs';

export const protobufProtocol = 'kraken.protobuf.v1';
const Frame = kraken.sync.v1.Frame;

function struct(object) {
  return { fields: Object.fromEntries(Object.entries(object)
    .filter(([, value]) => value !== undefined)
    .map(([key, value]) => [key, encodeValue(value)])) };
}

function encodeValue(value) {
  if (value === null) return { nullValue: 0 };
  if (Array.isArray(value)) return { listValue: { values: value.map(encodeValue) } };
  if (typeof value === 'object') return { structValue: struct(value) };
  if (typeof value === 'string') return { stringValue: value };
  if (typeof value === 'boolean') return { boolValue: value };
  if (typeof value === 'number' && Number.isFinite(value) && Math.abs(value) <= Number.MAX_SAFE_INTEGER) {
    return { numberValue: value };
  }
  throw new Error('Unsupported Protobuf field value');
}

function object(value) {
  return Object.fromEntries(Object.entries(value.fields)
    .map(([key, item]) => [key, decodeValue(item)]));
}

function decodeValue(value) {
  switch (value.kind) {
    case 'nullValue':
      if (value.nullValue === 0) return null;
      break;
    case 'numberValue':
      if (Number.isFinite(value.numberValue) && Math.abs(value.numberValue) <= Number.MAX_SAFE_INTEGER) {
        return value.numberValue;
      }
      break;
    case 'stringValue': return value.stringValue;
    case 'boolValue': return value.boolValue;
    case 'structValue': return object(value.structValue);
    case 'listValue': return value.listValue.values.map(decodeValue);
  }
  throw new Error('Invalid Protobuf field value');
}

export function encodeRequest(requestId, command) {
  return Frame.encode({ version: 1, request_id: requestId, command: struct(command) }).finish();
}

export function decodeRequest(bytes) {
  if (!(bytes instanceof Uint8Array) || bytes.byteLength > 512 * 1024) {
    throw new Error('Invalid Protobuf request');
  }
  const frame = Frame.decode(bytes);
  if (frame.version !== 1 || frame.payload !== 'command' || !frame.request_id ||
      frame.request_id.length > 128 || /[\u0000-\u001f\u007f]/.test(frame.request_id)) {
    throw new Error('Invalid Protobuf request');
  }
  return { requestId: frame.request_id, command: object(frame.command) };
}

export function encodeReply(requestId, result) {
  return Frame.encode({ version: 1, request_id: requestId, result: struct(result) }).finish();
}

export function decodeServerFrame(bytes) {
  if (!(bytes instanceof ArrayBuffer) || bytes.byteLength > 512 * 1024) {
    throw new Error('Invalid Protobuf frame size or type');
  }
  const frame = Frame.decode(new Uint8Array(bytes));
  if (frame.version !== 1) throw new Error('Unsupported Protobuf version');
  const header = { version: 1, request_id: frame.request_id };
  switch (frame.payload) {
    case 'result': return { ...header, type: 'reply', result: object(frame.result) };
    case 'error': return { ...header, type: 'error', code: frame.error.code, message: frame.error.message };
    case 'event': return { version: 1, type: 'event', event: object(frame.event) };
    default: throw new Error('Invalid Protobuf server frame');
  }
}

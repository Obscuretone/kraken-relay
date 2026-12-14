// Exercise the shipped module without a browser, a service or a real identity.
import assert from "node:assert/strict";
import { encodeRequest, decodeRequest, encodeReply, decodeServerFrame, protobufProtocol } from "../web/sync/protobuf.mjs";

assert.equal(protobufProtocol, "kraken.protobuf.v1");
const command = { type: "identify_frontend", identity: { key: "ab".repeat(32), name: "Phone" } };
const wire = Buffer.from(
  "0801120265311a89010a1b0a047479706512131a116964656e746966795f66726f6e74656e64" +
  "0a6a0a086964656e74697479125e2a5c0a490a036b657912421a40" + "6162".repeat(32) +
  "0a0f0a046e616d6512071a0550686f6e65", "hex"
);
assert.deepEqual(Buffer.from(encodeRequest("e1", command)), wire);
assert.deepEqual(decodeRequest(wire), { requestId: "e1", command });
const ack = Buffer.from("08011202653122140a120a0474797065120a1a086163636570746564", "hex");
assert.deepEqual(Buffer.from(encodeReply("e1", { type: "accepted" })), ack);
assert.deepEqual(decodeServerFrame(Uint8Array.from(ack).buffer), {
  version: 1, request_id: "e1", type: "reply", result: { type: "accepted" }
});
const nested = { values: [true, false, "🙂", { count: 42 }, null] };
assert.deepEqual(decodeRequest(encodeRequest("test", nested)).command, nested);
assert.throws(() => decodeRequest(ack));
assert.throws(() => decodeRequest(encodeRequest("", command)));
assert.throws(() => decodeRequest(encodeRequest("bad\nid", command)));
assert.throws(() => decodeServerFrame(new ArrayBuffer(512 * 1024 + 1)));
assert.throws(() => encodeRequest("id", { invalid: Infinity }));
console.log("PASS  v1 request, reply, nested values and invalid inputs");

/**
 * What happens to devices, buffers and the connection itself when a session ends, a
 * node is redeployed or the broker cannot be reached.
 */
var helper = require("node-red-node-test-helper");
var sparkplugNode = require("../mqtt-sparkplug-plus.js");
var should = require("should");
var mqtt = require("mqtt");
var http = require("http");
var pako = require("pako");

var spPayload = require('sparkplug-payload').get("spBv1.0");
helper.init(require.resolve('node-red'));

let testBroker = process.env.TEST_BROKER || 'mqtt://localhost';
const _brokerUrl = new URL(testBroker.replace(/^mqtt(s?)/, 'http$1'));

const GROUP = "Connection State";
const HOST = "ConnectionStateHost";

let monitor = null;
let messages = []; // everything seen in GROUP, in order

function brokerNode(overrides) {
	return Object.assign({
		id: "b1", type: "mqtt-sparkplug-broker", name: "Broker",
		deviceGroup: GROUP, eonName: "EoN",
		broker: _brokerUrl.hostname, port: _brokerUrl.port || "1883",
		username: _brokerUrl.username, password: _brokerUrl.password,
		clientid: "", keepalive: "60", enableStoreForward: false, primaryScada: ""
	}, overrides);
}

function deviceNode(id, name, overrides) {
	return Object.assign({
		id: id, type: "mqtt sparkplug device", name: name, broker: "b1",
		metrics: { a: { dataType: "Int32" } }, wires: [["h1"]]
	}, overrides);
}

const helperNode = { id: "h1", type: "helper" };

const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));

/** Wait for a condition, and fail with its description if it is never met. */
async function until(what, condition) {
	for (let i = 0; i < 300; i++) {
		if (condition()) { return; }
		await sleep(10);
	}
	throw new Error("Timed out waiting for: " + what);
}

const load = flow => new Promise(resolve => helper.load(sparkplugNode, flow, {}, resolve));
const send = (value, name) => helper.getNode("d1").receive({ payload: { metrics: [{ name: name || "a", value: value }] } });
/** e.g. ["NBIRTH", "DBIRTH/D1"] */
const seen = () => messages.map(m => m.topic.split("/")[2] + (m.topic.split("/")[4] ? "/" + m.topic.split("/")[4] : ""));
const count = type => seen().filter(t => t === type).length;
const publishState = online => monitor.publish("spBv1.0/STATE/" + HOST,
	JSON.stringify({ online: online, timestamp: Date.now() }), { retain: true });

async function loadAndBirth(flow) {
	await load(flow);
	await until("NBIRTH", () => count("NBIRTH") === 1);
	send(1);
	await until("DBIRTH", () => count("DBIRTH/D1") === 1);
}

describe("sparkplug connection state", function () {
	this.timeout(10000);

	beforeEach(async function () {
		messages = [];
		await new Promise(resolve => helper.startServer(resolve));
		monitor = mqtt.connect(testBroker);
		await new Promise(resolve => monitor.on("connect", resolve));
		monitor.on("message", (topic, message) => {
			messages.push({ topic: topic, payload: spPayload.decodePayload(message) });
		});
		await new Promise(resolve => monitor.subscribe(`spBv1.0/${GROUP}/#`, resolve));
	});

	afterEach(async function () {
		await helper.unload();
		await new Promise(resolve => helper.stopServer(resolve));
		await new Promise(resolve => monitor.publish("spBv1.0/STATE/" + HOST, "", { retain: true, qos: 1 }, resolve));
		await new Promise(resolve => monitor.end(false, {}, resolve));
	});

	describe("buffering", function () {
		it("should send everything the out node buffered", async function () {
			await load([
				brokerNode({ enableStoreForward: true, primaryScada: HOST }),
				{ id: "o1", type: "mqtt sparkplug out", topic: `spBv1.0/${GROUP}/DCMD/EoN/X`, broker: "b1" }
			]);
			await until("connection", () => helper.getNode("b1").connected);
			for (let i = 0; i < 5; i++) {
				helper.getNode("o1").receive({ payload: { metrics: [{ name: "a", type: "Int32", value: i }] } });
			}
			await until("5 queued messages", () => (helper.getNode("b1").queue.ddata || []).length === 5);
			publishState(true);
			await until("5 messages", () => count("DCMD/X") === 5);
			messages.filter(m => /DCMD/.test(m.topic)).map(m => m.payload.metrics[0].value).should.eql([0, 1, 2, 3, 4]);
		});

		it("should keep the rest of the buffer when the session ends while sending it", async function () {
			await load([brokerNode({ enableStoreForward: true, primaryScada: HOST }), deviceNode("d1", "D1")]);
			await until("connection", () => helper.getNode("b1").connected);
			let broker = helper.getNode("b1");
			for (let i = 0; i < 20; i++) { send(i); }
			await until("20 queued messages", () => (broker.queue.D1 || []).length === 20);

			// The session ends right after the 5th buffered message
			let sent = 0;
			let publish = broker.publish;
			broker.publish = function (msg, bypassQueue, done) {
				publish.call(broker, msg, bypassQueue, done);
				if (/DDATA/.test(msg.topic) && ++sent === 5) { broker.resetDeviceBirths(); }
			};
			publishState(true);
			await until("5 messages", () => count("DDATA/D1") === 5);
			await sleep(100);
			broker.queue.D1.length.should.eql(15);

			helper.getNode("d1").trySendBirth(() => {});
			await until("the rest", () => count("DDATA/D1") === 20);
			messages.filter(m => /DDATA/.test(m.topic)).map(m => m.payload.metrics[0].value)
				.should.eql(Array.from({ length: 20 }, (_, i) => i));
		});
	});

	describe("end of a session", function () {
		it("should not send DDATA after the NDEATH when the Primary Host goes offline", async function () {
			await load([brokerNode({ primaryScada: HOST }), deviceNode("d1", "D1")]);
			await until("connection", () => helper.getNode("b1").connected);
			publishState(true);
			await until("NBIRTH", () => count("NBIRTH") === 1);
			send(1);
			await until("DBIRTH", () => count("DBIRTH/D1") === 1);

			messages = [];
			publishState(false);
			await until("NDEATH", () => count("NDEATH") === 1);
			send(2);
			await until("reconnect", () => helper.getNode("b1").connected && !helper.getNode("b1").deathSent);
			send(3);
			await sleep(200);
			seen().should.eql(["NDEATH"]);

			publishState(true);
			await until("DBIRTH", () => count("DBIRTH/D1") === 1);
			seen().should.eql(["NDEATH", "NBIRTH", "DBIRTH/D1"]);
			messages[2].payload.metrics[0].value.should.eql(3);
		});

		it("should buffer, not send, until the Primary Host is known to be ONLINE after a reconnect", async function () {
			await load([brokerNode({ enableStoreForward: true, primaryScada: HOST }), deviceNode("d1", "D1")]);
			let broker = helper.getNode("b1");
			await until("connection", () => broker.connected);
			// Not retained, so that the STATE does not arrive by itself after the reconnect
			monitor.publish("spBv1.0/STATE/" + HOST, JSON.stringify({ online: true, timestamp: Date.now() }));
			await until("NBIRTH", () => count("NBIRTH") === 1);
			send(1);
			await until("DBIRTH", () => count("DBIRTH/D1") === 1);

			broker.client.options.reconnectPeriod = 50;
			broker.client.stream.destroy();
			await until("disconnect", () => !broker.connected);
			await until("reconnect", () => broker.connected);
			messages = [];
			send(2);
			send(3);
			await sleep(200);
			count("DDATA/D1").should.eql(0);
			broker.queue.D1.length.should.eql(2);

			publishState(true);
			await until("buffered DDATA", () => count("DDATA/D1") === 2);
			seen().filter(t => t !== "NDEATH").should.eql(["NBIRTH", "DBIRTH/D1", "DDATA/D1", "DDATA/D1"]);
		});

		it("should call done for a message that is kept for the next DBIRTH", async function () {
			await load([brokerNode({ primaryScada: HOST }), deviceNode("d1", "D1")]);
			await until("connection", () => helper.getNode("b1").connected);
			await new Promise(resolve => helper.getNode("d1")._inputCallback(
				{ payload: { metrics: [{ name: "a", value: 1 }] } }, () => {}, resolve));
		});
	});

	describe("redeploy", function () {
		it("should send a DDEATH when only the device is redeployed, and handle DCMD once", async function () {
			await loadAndBirth([brokerNode(), deviceNode("d1", "D1"), deviceNode("d2", "D2"), helperNode]);
			let broker = helper.getNode("b1");

			await helper.setFlows([brokerNode(), deviceNode("d1", "D1", { bufferDevice: true }), deviceNode("d2", "D2"), helperNode], "nodes");
			helper.getNode("b1").should.equal(broker); // still the same connection
			await until("DDEATH", () => count("DDEATH/D1") === 1);
			count("NDEATH").should.eql(0);

			let commands = 0;
			helper.getNode("h1").on("input", () => commands++);
			monitor.publish(`spBv1.0/${GROUP}/DCMD/EoN/D1`, Buffer.from(spPayload.encodePayload({
				timestamp: Date.now(), metrics: [{ name: "a", type: "Int32", value: 1 }]
			})));
			await until("DCMD", () => commands > 0);
			await sleep(100);
			commands.should.eql(1);
		});

		it("should send a DDEATH and unsubscribe when the device is deleted", async function () {
			await loadAndBirth([brokerNode(), deviceNode("d1", "D1"), deviceNode("d2", "D2"), helperNode]);
			await helper.setFlows([brokerNode(), deviceNode("d2", "D2"), helperNode], "nodes");
			await until("DDEATH", () => count("DDEATH/D1") === 1);
			Object.keys(helper.getNode("b1").subscriptions).filter(t => /DCMD/.test(t))
				.should.eql([`spBv1.0/${GROUP}/DCMD/EoN/D2`]);
		});

		it("should send DDEATH before NDEATH when everything stops", async function () {
			await loadAndBirth([deviceNode("d1", "D1"), brokerNode()]);
			await helper.clearFlows();
			await until("NDEATH", () => count("NDEATH") > 0);
			seen().slice(0, 4).should.eql(["NBIRTH", "DBIRTH/D1", "DDEATH/D1", "NDEATH"]);
			count("DDEATH/D1").should.eql(1);
		});

		it("should try again after a redeploy when the broker was unreachable", async function () {
			let unreachable = brokerNode({ broker: "127.0.0.1", port: "1" });
			await load([unreachable, deviceNode("d1", "D1"), helperNode]);
			let broker = helper.getNode("b1");
			await until("connection error", () => broker.lastConnectionError);
			let first = broker.client;

			// The config node is unchanged, and so is not restarted
			await helper.setFlows([unreachable, deviceNode("d1", "D1", { bufferDevice: true }), helperNode], "nodes");
			helper.getNode("b1").should.equal(broker);
			broker.client.should.not.equal(first);
			broker.connecting.should.eql(true);
		});
	});

	describe("rename", function () {
		const rename = { command: { node: { set_name: "EoN2" } } };
		const rebirth = name => monitor.publish(`spBv1.0/${GROUP}/NCMD/${name}`, Buffer.from(spPayload.encodePayload({
			timestamp: Date.now(), metrics: [{ name: "Node Control/Rebirth", type: "Boolean", value: true }]
		})));
		const topics = () => messages.map(m => m.topic.replace(`spBv1.0/${GROUP}/`, "")).filter(t => !/NCMD/.test(t));

		it("should end the session of the old name and birth with the new one", async function () {
			await loadAndBirth([brokerNode(), deviceNode("d1", "D1"), helperNode]);
			messages = [];
			helper.getNode("d1").receive(rename);
			await until("DBIRTH", () => topics().includes("DBIRTH/EoN2/D1"));
			topics().should.eql(["DDEATH/EoN/D1", "NDEATH/EoN", "NBIRTH/EoN2", "DBIRTH/EoN2/D1"]);

			let broker = helper.getNode("b1");
			broker.client.options.will.topic.should.eql(`spBv1.0/${GROUP}/NDEATH/EoN2`);
			should(broker.lastConnectionError).be.null();
		});

		it("should only handle NCMD for the new name", async function () {
			await loadAndBirth([brokerNode(), deviceNode("d1", "D1"), helperNode]);
			helper.getNode("d1").receive(rename);
			await until("DBIRTH", () => topics().includes("DBIRTH/EoN2/D1"));
			await sleep(100);

			messages = [];
			rebirth("EoN");
			await sleep(200);
			topics().should.eql([]);
			rebirth("EoN2");
			await until("DBIRTH", () => topics().length >= 2);
			await sleep(100);
			topics().should.eql(["NBIRTH/EoN2", "DBIRTH/EoN2/D1"]);
		});

		it("should use the new name when renamed while disconnected", async function () {
			await loadAndBirth([brokerNode(), deviceNode("d1", "D1"), helperNode]);
			let broker = helper.getNode("b1");
			broker.client.options.reconnectPeriod = 200;
			broker.client.stream.destroy();
			await until("disconnect", () => !broker.connected);
			messages = [];
			helper.getNode("d1").receive(rename);
			await until("DBIRTH", () => topics().includes("DBIRTH/EoN2/D1"));
			broker.client.options.will.topic.should.eql(`spBv1.0/${GROUP}/NDEATH/EoN2`);
			Object.keys(broker.subscriptions).sort().should.eql([
				`spBv1.0/${GROUP}/DCMD/EoN2/D1`, `spBv1.0/${GROUP}/NCMD/EoN2`]);
		});

		it("should output a DCMD once after a rename", async function () {
			await loadAndBirth([brokerNode(), deviceNode("d1", "D1"), helperNode]);
			let commands = [];
			helper.getNode("h1").on("input", msg => commands.push(msg.topic));
			helper.getNode("d1").receive(rename);
			await until("DBIRTH", () => topics().includes("DBIRTH/EoN2/D1"));
			await sleep(100);
			["EoN", "EoN2"].forEach(name => monitor.publish(`spBv1.0/${GROUP}/DCMD/${name}/D1`, Buffer.from(spPayload.encodePayload({
				timestamp: Date.now(), metrics: [{ name: "a", type: "Int32", value: 1 }]
			}))));
			await sleep(200);
			commands.should.eql([`spBv1.0/${GROUP}/DCMD/EoN2/D1`]);
		});
	});

	describe("reconnect", function () {
		async function reconnect(broker) {
			broker.client.options.reconnectPeriod = 50;
			broker.client.stream.destroy();
			await until("disconnect", () => !broker.connected);
			await until("reconnect", () => broker.connected);
		}

		it("should birth once per Rebirth command, also after reconnecting", async function () {
			await loadAndBirth([brokerNode(), deviceNode("d1", "D1"), helperNode]);
			await reconnect(helper.getNode("b1"));
			await reconnect(helper.getNode("b1"));
			await until("births", () => count("DBIRTH/D1") === 3);
			await sleep(100);
			messages = [];
			monitor.publish(`spBv1.0/${GROUP}/NCMD/EoN`, Buffer.from(spPayload.encodePayload({
				timestamp: Date.now(), metrics: [{ name: "Node Control/Rebirth", type: "Boolean", value: true }]
			})));
			await until("DBIRTH", () => count("DBIRTH/D1") > 0);
			await sleep(100);
			count("NBIRTH").should.eql(1);
			count("DBIRTH/D1").should.eql(1);
		});

		it("should not start a second client on a connect command while reconnecting", async function () {
			await loadAndBirth([brokerNode(), deviceNode("d1", "D1"), helperNode]);
			let broker = helper.getNode("b1");
			let client = broker.client;
			client.options.reconnectPeriod = 200;
			client.stream.destroy();
			await until("disconnect", () => !broker.connected);
			helper.getNode("d1").receive({ command: { node: { connect: true } } });
			broker.client.should.equal(client);
			await until("reconnect", () => broker.connected);
			await until("birth", () => count("DBIRTH/D1") === 2);
		});
	});

	describe("proxy", function () {
		const vars = ["http_proxy", "HTTP_PROXY", "no_proxy", "NO_PROXY"];
		let saved, proxy;

		beforeEach(async function () {
			saved = vars.map(v => process.env[v]);
			vars.forEach(v => delete process.env[v]);
			proxy = http.createServer();
			await new Promise(resolve => proxy.listen(0, "127.0.0.1", resolve));
		});

		afterEach(function () {
			vars.forEach((v, i) => {
				if (saved[i] === undefined) { delete process.env[v]; } else { process.env[v] = saved[i]; }
			});
			proxy.close();
		});

		["http://", ""].forEach(scheme => {
			it(`should connect to a websocket broker through HTTP_PROXY=${scheme}host:port`, async function () {
				process.env.HTTP_PROXY = `${scheme}127.0.0.1:${proxy.address().port}`;
				let target = new Promise(resolve => proxy.on("connect", (req, socket) => {
					socket.destroy();
					resolve(req.url);
				}));
				await load([brokerNode({ broker: "ws://broker.invalid:9001" }), deviceNode("d1", "D1")]);
				(await target).should.eql("broker.invalid:9001");
			});
		});
	});

	describe("metric values", function () {
		const cases = [
			["Bytes", Buffer.from([1, 2, 3]), v => Array.from(v).should.eql([1, 2, 3])],
			["Bytes", new Uint8Array([4, 5]), v => Array.from(v).should.eql([4, 5])],
			["Int64", 5n, v => Number(v).should.eql(5)],
			["Int64", -9007199254740993n, v => v.toSigned().toString().should.eql("-9007199254740993")],
			["UInt64", 18446744073709551615n, v => v.toString().should.eql("18446744073709551615")],
			["Int32", 7n, v => v.should.eql(7)],
			["Double", NaN, v => v.should.be.NaN()],
			["Float", -Infinity, v => v.should.eql(-Infinity)],
			["Int32", NaN, v => should(v).be.null()],
			["Int32", undefined, v => should(v).be.null()]
		];

		["", "GZIP"].forEach(compressAlgorithm => {
			it(`should send values that JSON cannot carry${compressAlgorithm && " (compressed)"}`, async function () {
				let metrics = {};
				cases.forEach(([type], i) => metrics["m" + i] = { dataType: type });
				await load([brokerNode({ compressAlgorithm }), deviceNode("d1", "D1", { metrics })]);
				await until("NBIRTH", () => count("NBIRTH") === 1);
				let input = cases.map(([, value], i) => ({ name: "m" + i, value }));
				helper.getNode("d1").receive({ payload: { metrics: input } });
				await until("DBIRTH", () => count("DBIRTH/D1") === 1);

				let payload = messages.find(m => /DBIRTH/.test(m.topic)).payload;
				if (compressAlgorithm) { payload = spPayload.decodePayload(pako.inflate(payload.body)); }
				payload.metrics.length.should.eql(cases.length);
				cases.forEach(([, , verify], i) => verify(payload.metrics[i].value));
			});
		});

		it("should send array metrics given as typed arrays or BigInts", async function () {
			let sparkplugArrays = require("../sparkplug-array-types");
			await load([brokerNode(), deviceNode("d1", "D1", { metrics: { u: { dataType: "UInt8Array" }, i: { dataType: "Int64Array" } } })]);
			await until("NBIRTH", () => count("NBIRTH") === 1);
			let raw = new Promise(resolve => monitor.on("message", (topic, message) => /DBIRTH/.test(topic) && resolve(message)));
			helper.getNode("d1").receive({ payload: { metrics: [{ name: "u", value: new Uint8Array([1, 255]) }, { name: "i", value: [1n, -2n] }] } });
			sparkplugArrays.decodePayload(await raw, spPayload.decodePayload).metrics.map(m => m.value).should.eql([[1, 255], [1, -2]]);
		});

		it("should send a BigInt template member", async function () {
			let template = { name: "T", type: "Template", value: { version: "", isDefinition: true, metrics: [{ name: "n", type: "Int64" }], parameters: [] } };
			await load([brokerNode({ templates: [JSON.stringify(template)] }), deviceNode("d1", "D1", { metrics: { t: { dataType: "T" } } })]);
			await until("NBIRTH", () => count("NBIRTH") === 1);
			send(5n, "t/n");
			await until("DBIRTH", () => count("DBIRTH/D1") === 1);
			let birth = messages.find(m => /DBIRTH/.test(m.topic)).payload;
			Number(birth.metrics[0].value.metrics[0].value).should.eql(5);
		});

		it("should not modify or share the values in the message", async function () {
			await load([brokerNode(), deviceNode("d1", "D1", { metrics: { a: { dataType: "Bytes" } } })]);
			let msg = { payload: { metrics: [{ name: "a", value: Buffer.from([1, 2]) }] } };
			helper.getNode("d1")._inputCallback(msg, () => {}, () => {});
			msg.payload.metrics.should.eql([{ name: "a", value: Buffer.from([1, 2]) }]);
			msg.payload.metrics[0].value[0] = 9;
			helper.getNode("d1").latestMetrics.a.value[0].should.eql(1);
		});
	});
});

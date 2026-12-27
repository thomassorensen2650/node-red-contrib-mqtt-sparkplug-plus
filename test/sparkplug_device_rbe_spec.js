/**
 * Report by Exception (#14): the device node's option to leave unchanged metrics out
 * of DDATA.
 *
 * Every test ends by sending a value that must be published, and then compares the full
 * list of DDATA messages. A metric that should have been filtered therefore shows up as
 * an extra entry, without having to wait for "nothing" to arrive.
 */
var helper = require("node-red-node-test-helper");
var sparkplugNode = require("../mqtt-sparkplug-plus.js");
require("should");
var mqtt = require("mqtt");

var spPayload = require('sparkplug-payload').get("spBv1.0");
helper.init(require.resolve('node-red'));

let testBroker = process.env.TEST_BROKER || 'mqtt://localhost';
const _brokerUrl = new URL(testBroker.replace(/^mqtt(s?)/, 'http$1'));

const GROUP = "RBE Devices";
const HOST = "RBE-HOST";
const STATE_TOPIC = "spBv1.0/STATE/" + HOST;
const MOTOR = {
	name: "Motor", type: "Template",
	value: {
		version: "1", isDefinition: true, parameters: [],
		metrics: [
			{ name: "speed", type: "Int32" },
			{ name: "table", type: "DataSet" },
			{ name: "bearing", type: "Template", templateRef: "Bearing" }
		]
	}
};
const BEARING = {
	name: "Bearing", type: "Template",
	value: {
		version: "1", isDefinition: true, parameters: [],
		metrics: [{ name: "temp", type: "Int32" }, { name: "wear", type: "Int32" }]
	}
};

var client = null;
var messages = []; // [{ type, metrics }] in the order they arrived
var device = null;

/** Wait until `count` messages of `type` have arrived. */
async function waitFor(type, count) {
	for (let i = 0; i < 300; i++) {
		if (ofType(type).length >= count) { return ofType(type); }
		await new Promise(r => setTimeout(r, 5));
	}
	throw new Error(`Expected ${count} ${type}, got ${JSON.stringify(ofType(type))}`);
}

function ofType(type) {
	return messages.filter(m => m.type === type).map(m => m.metrics);
}

/** Reduce decoded metrics to { name: value }, with Template Instances as nested objects. */
function values(metrics) {
	return metrics.reduce((acc, m) => {
		let isInstance = m.value && Array.isArray(m.value.metrics);
		acc[m.name] = isInstance ? values(m.value.metrics) : (m.value && m.value.toNumber ? m.value.toNumber() : m.value);
		return acc;
	}, {});
}

async function start(metrics, deviceOptions, brokerOptions) {
	client = mqtt.connect(testBroker);
	client.on('message', (topic, message) => {
		let type = topic.split("/")[2];
		if (topic.startsWith("spBv1.0/" + GROUP + "/")) {
			messages.push({ type: type, metrics: spPayload.decodePayload(Buffer.from(message)).metrics });
		}
	});
	await new Promise((resolve, reject) => client.on('connect', () =>
		client.subscribe('spBv1.0/' + GROUP + '/#', err => err ? reject(err) : resolve())));

	await new Promise(resolve => helper.load(sparkplugNode, [
		Object.assign({
			id: "n1", type: "mqtt sparkplug device", name: "D1", broker: "b1",
			metrics: metrics, reportByException: true
		}, deviceOptions),
		Object.assign({
			id: "b1", type: "mqtt-sparkplug-broker", name: "RBE Broker",
			deviceGroup: GROUP, eonName: "RBE-EoN",
			broker: _brokerUrl.hostname, port: _brokerUrl.port || '1883',
			clientid: "", usetls: false, protocolVersion: "4", keepalive: "60", cleansession: true,
			enableStoreForward: false, primaryScada: ""
		}, brokerOptions)
	], { b1: { user: _brokerUrl.username || '', password: _brokerUrl.password || '' } }, resolve));
	device = helper.getNode("n1");
}

function send(...metrics) {
	device.receive({ payload: { metrics: metrics } });
}

function command(name) {
	device.receive({ command: { device: { [name]: true } } });
}

/** Retained, as the node may not have subscribed yet. Cleared again in afterEach. */
function hostOnline() {
	client.publish(STATE_TOPIC, JSON.stringify({ online: true, timestamp: Date.now() }), { retain: true });
}

const m = (name, value, extra) => Object.assign({ name: name, value: value }, extra);
const INT = { dataType: "Int32" };
const table = (...cells) => ({ numOfColumns: 1, columns: ["c"], types: ["String"], rows: cells.map(c => [c]) });

describe('mqtt sparkplug device node - Report by Exception', function () {

	beforeEach(function (done) {
		messages = [];
		helper.startServer(done);
	});

	afterEach(async function () {
		await helper.unload();
		helper.stopServer();
		if (client) {
			await new Promise(resolve => client.publish(STATE_TOPIC, "", { retain: true, qos: 1 }, resolve));
			client.end(true);
			client = null;
		}
	});

	it('should send unchanged metrics when the option is not set', async function () {
		await start({ a: INT }, { reportByException: undefined });
		send(m("a", 1));
		await waitFor("DBIRTH", 1);
		send(m("a", 1));
		send(m("a", 1));
		(await waitFor("DDATA", 2)).map(values).should.eql([{ a: 1 }, { a: 1 }]);
	});

	it('should only send metrics that changed since the DBIRTH or last DDATA', async function () {
		await start({ a: INT, b: INT });
		send(m("a", 1), m("b", 1));
		await waitFor("DBIRTH", 1);
		send(m("a", 1), m("b", 1));
		send(m("a", 1), m("b", 2));
		send(m("a", 1), m("b", 2));
		send(m("a", null), m("b", 2));
		send(m("a", null), m("b", 1));
		(await waitFor("DDATA", 3)).map(values).should.eql([{ b: 2 }, { a: null }, { b: 1 }]);
	});

	it('should compare a repeated metric with the one before it in the message', async function () {
		await start({ a: INT });
		send(m("a", 1));
		await waitFor("DBIRTH", 1);
		send(m("a", 2), m("a", 2), m("a", 1));
		(await waitFor("DDATA", 1))[0].map(x => x.value).should.eql([2, 1]);
	});

	it('should work with aliases', async function () {
		await start({ a: INT, b: INT }, {}, { aliasMetrics: true });
		send(m("a", 1), m("b", 1));
		await waitFor("DBIRTH", 1);
		send(m("a", 2), m("b", 1));
		send(m("a", 2), m("b", 1));
		send(m("a", 2), m("b", 3));
		(await waitFor("DDATA", 2)).map(d => d.map(x => x.value)).should.eql([[2], [3]]);
	});

	it('should send a metric when only its properties changed', async function () {
		let quality = q => ({ properties: { Quality: { type: "Int32", value: q } } });
		await start({ a: INT });
		send(m("a", 1));
		await waitFor("DBIRTH", 1);
		send(m("a", 1, quality(0)));
		send(m("a", 1, quality(0)));
		send(m("a", 1)); // Quality is only required when it is not GOOD
		let data = await waitFor("DDATA", 2);
		data.length.should.eql(2);
		data[0][0].properties.Quality.value.should.eql(0);
		data[1][0].should.not.have.property("properties");
	});

	it('should not see properties from the definition as changed', async function () {
		await start({ a: { dataType: "Int32", properties: { engUnits: { type: "String", value: "inHg" } } } });
		send(m("a", 1));
		(await waitFor("DBIRTH", 1))[0][0].properties.engUnits.value.should.eql("inHg");
		send(m("a", 1));
		send(m("a", 2));
		(await waitFor("DDATA", 1)).map(values).should.eql([{ a: 2 }]);
	});

	it('should always send historical metrics, without affecting the current value', async function () {
		await start({ a: INT });
		send(m("a", 1));
		await waitFor("DBIRTH", 1);
		send(m("a", 1, { isHistorical: true, timestamp: 1000 }));
		send(m("a", 5, { isHistorical: true, timestamp: 2000 }));
		send(m("a", 1));
		send(m("a", 5));
		(await waitFor("DDATA", 3)).map(d => [d[0].value, !!d[0].isHistorical])
			.should.eql([[1, true], [5, true], [5, false]]);
	});

	it('should send every metric in a rebirth, with the timestamp of the last value received', async function () {
		await start({ a: INT, b: INT });
		send(m("a", 1), m("b", 1));
		await waitFor("DBIRTH", 1);
		send(m("a", 1, { timestamp: 123456 }), m("b", 1));
		command("rebirth");
		let birth = (await waitFor("DBIRTH", 2))[1];
		values(birth).should.eql({ a: 1, b: 1 });
		birth[0].timestamp.toNumber().should.eql(123456);
		ofType("DDATA").should.eql([]);
	});

	it('should birth on an unchanged value after a DDEATH', async function () {
		await start({ a: INT });
		send(m("a", 1));
		await waitFor("DBIRTH", 1);
		command("death");
		send(m("a", 1));
		(await waitFor("DBIRTH", 2)).map(values).should.eql([{ a: 1 }, { a: 1 }]);
	});

	it('should not see values as sent when the message could not be encoded', async function () {
		await start({ a: INT, big: { dataType: "Int64" } });
		send(m("a", 1), m("big", 1));
		await waitFor("DBIRTH", 1);
		send(m("a", 2), m("big", "not-a-number"));
		send(m("a", 2));
		(await waitFor("DDATA", 1)).map(values).should.eql([{ a: 2 }]);
	});

	it('should only send the Template members that changed', async function () {
		await start({ m1: { dataType: "Motor" } }, {}, { templates: [MOTOR, BEARING] });
		send(m("m1/speed", 1), m("m1/bearing/temp", 20), m("m1/bearing/wear", 0));
		await waitFor("DBIRTH", 1);
		send(m("m1/speed", 1), m("m1/bearing/temp", 20));
		send(m("m1/speed", 2), m("m1/bearing/temp", 20));
		send(m("m1/speed", 2), m("m1/bearing/temp", 21), m("m1/bearing/wear", 0));
		send(m("m1/bearing/wear", 0));
		send(m("m1/speed", 3), m("m1/bearing/wear", 1));
		(await waitFor("DDATA", 3)).map(values).should.eql([
			{ m1: { speed: 2 } },
			{ m1: { bearing: { temp: 21 } } },
			{ m1: { speed: 3, bearing: { wear: 1 } } }
		]);
		command("rebirth");
		let motor = values((await waitFor("DBIRTH", 2))[1]).m1;
		motor.speed.should.eql(3);
		motor.bearing.should.eql({ temp: 21, wear: 1 });
	});

	it('should only send the changed members of a complete Template Instance', async function () {
		let instance = (speed, version) => m("m1", {
			templateRef: "Motor", isDefinition: false, version: version, parameters: [],
			metrics: [{ name: "speed", type: "Int32", value: speed }, { name: "extra", type: "Int32", value: 7 }]
		});
		await start({ m1: { dataType: "Motor" } }, {}, { templates: [MOTOR, BEARING] });
		send(instance(1, "1"));
		await waitFor("DBIRTH", 1);
		send(instance(1, "1")); // "extra" isn't in the definition, so not in the DBIRTH
		send(instance(1, "1"));
		send(instance(2, "1"));
		send(instance(2, "2")); // Another version: send it all
		send(instance(2, "2"));
		send(instance(3, "2"));
		(await waitFor("DDATA", 4)).map(values).should.eql([
			{ m1: { extra: 7 } }, { m1: { speed: 2 } }, { m1: { speed: 2, extra: 7 } }, { m1: { speed: 3 } }
		]);
	});

	it('should notice a changed DataSet, also when the flow reuses the object', async function () {
		await start({ ds: { dataType: "DataSet" }, m1: { dataType: "Motor" } }, {}, { templates: [MOTOR, BEARING] });
		let ds = table("x"), member = table("x");
		send(m("ds", ds), m("m1/table", member));
		await waitFor("DBIRTH", 1);
		send(m("ds", ds), m("m1/table", member));
		ds.rows[0][0] = "y";
		send(m("ds", ds), m("m1/table", member));
		member.rows[0][0] = "z";
		send(m("ds", ds), m("m1/table", member));
		let data = await waitFor("DDATA", 2);
		data.map(d => d.map(x => x.name)).should.eql([["ds"], ["m1"]]);
		data[0][0].value.rows.should.eql([["y"]]);
		data[1][0].value.metrics[0].value.rows.should.eql([["z"]]);
	});

	it('should compare the elements of array metrics', async function () {
		await start({ list: { dataType: "StringArray" } });
		let list = ["x", "y"];
		send(m("list", list));
		await waitFor("DBIRTH", 1);
		send(m("list", list));
		send(m("list", ["x", "y"]));
		list[1] = "z";
		send(m("list", list));
		(await waitFor("DDATA", 1)).map(d => d[0].name).should.eql(["list"]);
	});

	it('should call done when there is nothing to send', async function () {
		await start({ a: INT });
		send(m("a", 1));
		await waitFor("DBIRTH", 1);
		let completed = new Promise(resolve => { device._complete = resolve; }); // Called by done()
		send(m("a", 1));
		await completed;
		ofType("DDATA").should.eql([]);
	});

	it('should only queue changed metrics in Store Forward', async function () {
		await start({ a: INT, b: INT }, {}, { enableStoreForward: true, primaryScada: HOST });
		send(m("a", 1), m("b", 1));
		send(m("a", 1), m("b", 1));
		send(m("a", 1), m("b", 2));
		hostOnline();
		(await waitFor("DDATA", 2)).map(values).should.eql([{ a: 1, b: 1 }, { b: 2 }]);
		values((await waitFor("DBIRTH", 1))[0]).should.eql({ a: 1, b: 2 });
		send(m("a", 1), m("b", 2));
		send(m("a", 1), m("b", 3));
		(await waitFor("DDATA", 3)).slice(2).map(values).should.eql([{ b: 3 }]);
	});

	// Independent of Report by Exception
	it('should not mark metrics as historical in a rebirth after Store Forward', async function () {
		await start({ a: INT }, { reportByException: false }, { enableStoreForward: true, primaryScada: HOST });
		send(m("a", 1));
		hostOnline();
		(await waitFor("DDATA", 1))[0][0].isHistorical.should.eql(true);
		command("rebirth");
		let birth = (await waitFor("DBIRTH", 2))[1];
		birth[0].value.should.eql(1);
		(!!birth[0].isHistorical).should.eql(false);
	});
});

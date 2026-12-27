// End-to-end tests for the Sparkplug B 3.0 array datatypes (issue #102).
var helper = require("node-red-node-test-helper");
var sparkplugNode = require("../mqtt-sparkplug-plus.js");
var should = require("should");
var mqtt = require("mqtt");
var ProtoRoot = require("sparkplug-payload/lib/sparkplugPayloadProto");
var Payload = ProtoRoot.org.eclipse.tahu.protobuf.Payload;

helper.init(require.resolve('node-red'));
let testBroker = process.env.TEST_BROKER || 'mqtt://localhost';
const _brokerUrl = new URL(testBroker.replace(/^mqtt(s?)/, 'http$1'));
let brokerHost = _brokerUrl.hostname;
let brokerPort = _brokerUrl.port || '1883';
let brokerUsername = _brokerUrl.username || '';
let brokerPassword = _brokerUrl.password || '';
var client = null;

function brokerNode() {
	return {
		"id": "b1",
		"type": "mqtt-sparkplug-broker",
		"name": "Local Host",
		"deviceGroup": "My Devices",
		"eonName": "Node-Red",
		"broker": brokerHost,
		"port": brokerPort,
		"clientid": "",
		"usetls": false,
		"protocolVersion": "4",
		"keepalive": "60",
		"cleansession": true,
		"enableStoreForward": false,
		"primaryScada": "",
		"username": brokerUsername,
		"password": brokerPassword
	};
}

function metricByName(payload, name) {
	return payload.metrics.find(function (m) { return m.name === name; });
}

describe('mqtt sparkplug device node - array datatypes', function () {

	beforeEach(function (done) {
		helper.startServer(done);
	});

	afterEach(function (done) {
		helper.unload();
		helper.stopServer();
		if (client) {
			client.end(true);
			client = null;
		}
		setTimeout(done, 100);
	});

	it('publishes array metrics defined in the node config in DBIRTH and DDATA', function (done) {
		var flow = [
			{
				"id": "n1",
				"type": "mqtt sparkplug device",
				"name": "ARR1",
				"metrics": {
					"list": { "dataType": "StringArray" },
					"nums": { "dataType": "Int32Array" }
				},
				"broker": "b1"
			},
			brokerNode()
		];
		var n1;
		client = mqtt.connect(testBroker);
		client.on('connect', function () {
			client.subscribe('spBv1.0/My Devices/+/Node-Red/ARR1', function (err) {
				if (err) { return done(err); }
				helper.load(sparkplugNode, flow, {}, function () {
					n1 = helper.getNode("n1");
					n1.brokerConn.client.on('connect', function () {
						n1.receive({ payload: { metrics: [
							{ name: "list", value: ["ABC"] },
							{ name: "nums", value: [1, -2] }
						] } });
					});
				});
			});
		});

		client.on('message', function (topic, message) {
			try {
				var raw = Payload.decode(message);
				if (topic === "spBv1.0/My Devices/DBIRTH/Node-Red/ARR1") {
					var list = metricByName(raw, "list");
					list.datatype.should.equal(33);
					Buffer.from(list.bytesValue).toString("hex").should.equal("41424300");
					var nums = metricByName(raw, "nums");
					nums.datatype.should.equal(24);
					Buffer.from(nums.bytesValue).toString("hex").should.equal("01000000feffffff");
					n1.receive({ payload: { metrics: [{ name: "list", value: ["x", "y"] }] } });
				} else if (topic === "spBv1.0/My Devices/DDATA/Node-Red/ARR1") {
					raw.metrics.length.should.equal(1);
					raw.metrics[0].datatype.should.equal(33);
					Buffer.from(raw.metrics[0].bytesValue).toString("hex").should.equal("78007900");
					done();
				}
			} catch (e) {
				done(e);
			}
		});
	});

	it('accepts array datatypes in msg.definition (was "Invalid datatype StringArray")', function (done) {
		var flow = [
			{
				"id": "n1",
				"type": "mqtt sparkplug device",
				"name": "ARR2",
				"metrics": {},
				"broker": "b1"
			},
			brokerNode()
		];
		var n1;
		client = mqtt.connect(testBroker);
		client.on('connect', function () {
			client.subscribe('spBv1.0/My Devices/DBIRTH/Node-Red/ARR2', function (err) {
				if (err) { return done(err); }
				helper.load(sparkplugNode, flow, {}, function () {
					n1 = helper.getNode("n1");
					n1.on("call:error", function (call) {
						done(new Error("unexpected error: " + call.args[0]));
					});
					n1.brokerConn.client.on('connect', function () {
						n1.receive({
							definition: { "list": { "dataType": "StringArray" } },
							payload: { metrics: [{ name: "list", value: ["ABC"] }] }
						});
					});
				});
			});
		});

		client.on('message', function (topic, message) {
			try {
				var raw = Payload.decode(message);
				var list = metricByName(raw, "list");
				list.datatype.should.equal(33);
				Buffer.from(list.bytesValue).toString("hex").should.equal("41424300");
				done();
			} catch (e) {
				done(e);
			}
		});
	});

	it('mqtt sparkplug in decodes array metrics', function (done) {
		var flow = [
			{ "id": "n2", "type": "helper" },
			{
				"id": "in",
				"type": "mqtt sparkplug in",
				"topic": "spBv1.0/My Devices/DDATA/Node-Red/ARR3",
				"qos": "2",
				"broker": "b1",
				"wires": [["n2"]]
			},
			{
				"id": "out",
				"type": "mqtt sparkplug out",
				"topic": "spBv1.0/My Devices/DDATA/Node-Red/ARR3",
				"broker": "b1",
				"wires": []
			},
			brokerNode()
		];
		var metrics = [
			{ name: "list",  type: "StringArray",  value: ["ABC", "def"] },
			{ name: "flags", type: "BooleanArray", value: [true, false, true] },
			{ name: "d",     type: "DoubleArray",  value: [1.5, -2.25] }
		];
		helper.load(sparkplugNode, flow, {}, function () {
			var n2 = helper.getNode("n2");
			var out = helper.getNode("out");
			out.brokerConn.client.on("connect", function () {
				out.receive({ payload: { timestamp: new Date(), metrics: JSON.parse(JSON.stringify(metrics)), seq: 1 } });
			});
			n2.on("input", function (msg) {
				try {
					msg.payload.metrics.length.should.equal(metrics.length);
					msg.payload.metrics.forEach(function (m, i) {
						m.name.should.equal(metrics[i].name);
						m.type.should.equal(metrics[i].type);
						m.value.should.eql(metrics[i].value);
					});
					done();
				} catch (e) {
					done(e);
				}
			});
		});
	});
});

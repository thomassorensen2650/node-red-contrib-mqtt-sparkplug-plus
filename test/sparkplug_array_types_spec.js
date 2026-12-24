// Codec tests for the Sparkplug B 3.0 array datatypes (issue #102). No broker needed.
var should = require("should");
var Long = require("long");
var arrays = require("../sparkplug-array-types");
var lib = require("sparkplug-payload/lib/sparkplugbpayload");
var ProtoRoot = require("sparkplug-payload/lib/sparkplugPayloadProto");
var Payload = ProtoRoot.org.eclipse.tahu.protobuf.Payload;

function hex(buf) {
	return Buffer.from(buf).toString("hex");
}

function encode(payload) {
	return arrays.encodePayload(payload, lib.encodePayload);
}

function decode(bytes) {
	return arrays.decodePayload(bytes, lib.decodePayload);
}

describe('Sparkplug array datatypes', function () {

	describe('wire format (spec chapter 6, "Datatype Details")', function () {
		// Expected bytes follow the spec text (little-endian) and were cross-checked
		// against an independent DataView encoding. Some printed spec
		// examples do not: Int8Array -23 is 0xE9 (not 0xEF), and the Float/Double
		// examples are printed big-endian.
		var cases = [
			["Int8Array",     [-23, 123],               "e97b"],
			["Int16Array",    [-30000, 30000],          "d08a3075"],
			["Int32Array",    [-1, 315338746],          "fffffffffaafcb12"],
			["Int64Array",    ["-4270929666821191986", "-3601064768563266876"], "ce0672ac189cbac4c4ba9c18ac7206ce"],
			["UInt8Array",    [23, 250],                "17fa"],
			["UInt16Array",   [30, 52360],              "1e0088cc"],
			["UInt32Array",   [52, 3293969225],         "3400000049fb55c4"],
			["UInt64Array",   [52, "16444743074749521625"], "3400000000000000d99e02d1b27637e4"],
			["FloatArray",    [1.23, 89.341],           "a4709d3f98aeb242"],
			["DoubleArray",   [12.354213, 1022.9123213], "d7a205685bb528408e171c6f4cf78f40"],
			["BooleanArray",  [false, false, true, true, false, true, false, false, true, true, false, true], "0c00000034d0"],
			["StringArray",   ["ABC", "hello"],         "41424300" + "68656c6c6f00"],
			["DateTimeArray", [1256102875335, 1656107875000], "c7d0907524010000b8bab89781010000"]
		];

		cases.forEach(function (c) {
			it(c[0] + ' encodes to the spec byte layout', function () {
				var code = arrays.arrayTypeCode(c[0]);
				hex(arrays.encodeArray(code, c[1])).should.equal(c[2]);
			});
		});

		it('decodes each type back to its values', function () {
			var expected = {
				Int64Array: [Long.fromString("-4270929666821191986"), Long.fromString("-3601064768563266876")],
				UInt64Array: [52, Long.fromString("16444743074749521625", true)]
			};
			cases.forEach(function (c) {
				var code = arrays.arrayTypeCode(c[0]);
				var out = arrays.decodeArray(code, Buffer.from(c[2], "hex"));
				if (expected[c[0]]) {
					out.map(String).should.eql(expected[c[0]].map(String));
				} else if (c[0] === "FloatArray") {
					out[0].should.be.approximately(1.23, 1e-6);
					out[1].should.be.approximately(89.341, 1e-4);
				} else {
					out.should.eql(c[1]);
				}
			});
		});

		it('BooleanArray: first value is the most significant bit', function () {
			hex(arrays.encodeArray(32, [true])).should.equal("0100000080");
		});

		it('empty arrays encode to no bytes (BooleanArray: count only)', function () {
			hex(arrays.encodeArray(33, [])).should.equal("");
			hex(arrays.encodeArray(24, [])).should.equal("");
			hex(arrays.encodeArray(32, [])).should.equal("00000000");
		});

		it('DateTimeArray accepts Date objects and ISO strings', function () {
			var d = new Date(1656107875000);
			hex(arrays.encodeArray(34, [d, d.toISOString()]))
				.should.equal("b8bab89781010000b8bab89781010000");
		});

		it('64-bit elements accept BigInt, Long and a Long that went through JSON', function () {
			// The device node clones metrics with JSON.parse(JSON.stringify(m)), which
			// turns a Long into a plain { low, high, unsigned } object.
			var big = Long.fromString("-4270929666821191986");
			var ubig = Long.fromString("16444743074749521625", true);
			var values = [-4270929666821191986n, big, JSON.parse(JSON.stringify(big))];
			arrays.decodeArray(25, arrays.encodeArray(25, values)).map(String)
				.should.eql([big.toString(), big.toString(), big.toString()]);
			arrays.decodeArray(29, arrays.encodeArray(29, [ubig, JSON.parse(JSON.stringify(ubig))])).map(String)
				.should.eql([ubig.toString(), ubig.toString()]);
		});

		it('StringArray rejects an element containing NUL (it is the separator)', function () {
			(function () { arrays.encodeArray(33, ["a\u0000b"]); }).should.throw(/must not contain a NUL/);
		});

		it('BooleanArray decodes a bytes_value too short for its count header as []', function () {
			arrays.decodeArray(32, Buffer.from("0100", "hex")).should.eql([]);
		});

		it('decodes from a plain Uint8Array view, not only a Buffer', function () {
			var backing = new Uint8Array([0xff, 0x41, 0x42, 0x00, 0xff]);
			arrays.decodeArray(33, backing.subarray(1, 4)).should.eql(["AB"]);
		});

		it('arrayTypeCode ignores non-string and scalar types', function () {
			should(arrays.arrayTypeCode(undefined)).be.undefined();
			should(arrays.arrayTypeCode(33)).be.undefined();
			should(arrays.arrayTypeCode("Int32")).be.undefined();
		});

		it('StringArray tolerates a missing final terminator on decode', function () {
			arrays.decodeArray(33, Buffer.from("4142430044", "hex")).should.eql(["ABC", "D"]);
		});

		it('rejects a non-array value', function () {
			(function () { arrays.encodeArray(33, "ABC"); }).should.throw(/StringArray value must be an array/);
		});

		it('rejects invalid elements for every type instead of sending 0 / "null"', function () {
			var bad = {
				Int8Array: [null, undefined, "", "abc", NaN, Infinity],
				Int16Array: [null, "abc", NaN],
				Int32Array: [null, undefined, "", "x", NaN, {}],
				UInt8Array: [null, "abc"],
				UInt16Array: [null, "abc"],
				UInt32Array: [null, "abc"],
				Int64Array: [null, undefined, "", "abc", NaN],
				UInt64Array: [null, "abc"],
				FloatArray: [null, undefined, "", "abc"],
				DoubleArray: [null, "abc"],
				DateTimeArray: [null, undefined, "not a date"],
				BooleanArray: [null, undefined, "yes", 2],
				StringArray: [null, undefined]
			};
			Object.keys(bad).forEach(function (type) {
				var code = arrays.arrayTypeCode(type);
				bad[type].forEach(function (v) {
					var err = null;
					try { arrays.encodeArray(code, [v]); } catch (e) { err = e; }
					should(err).be.instanceOf(TypeError, type + " should reject " + String(v));
					err.message.should.match(new RegExp("is not a valid"));
				});
			});
		});

		it('accepts numeric strings and IEEE specials where they are valid', function () {
			arrays.decodeArray(24, arrays.encodeArray(24, ["7", " -3 "])).should.eql([7, -3]);
			var d = arrays.decodeArray(31, arrays.encodeArray(31, [NaN, Infinity, -Infinity, "1.5"]));
			isNaN(d[0]).should.be.true();
			d.slice(1).should.eql([Infinity, -Infinity, 1.5]);
			arrays.decodeArray(32, arrays.encodeArray(32, [true, 1, "true", false, 0, "false"]))
				.should.eql([true, true, true, false, false, false]);
		});

		it('rejects an out-of-range element', function () {
			(function () { arrays.encodeArray(22, [200]); }).should.throw(RangeError);
		});
	});

	describe('payload encode/decode', function () {

		it('sets datatype 33 and bytes_value on a StringArray metric (issue #102 repro)', function () {
			var bytes = encode({ timestamp: 1, metrics: [{ name: "list", type: "StringArray", value: ["ABC"] }] });
			var raw = Payload.decode(bytes);
			raw.metrics[0].datatype.should.equal(33);
			hex(raw.metrics[0].bytesValue).should.equal("41424300");

			var out = decode(bytes);
			out.metrics[0].type.should.equal("StringArray");
			out.metrics[0].value.should.eql(["ABC"]);
		});

		it('round-trips every array type, mixed with scalar metrics', function () {
			var metrics = [
				{ name: "s",  type: "String",        value: "x" },
				{ name: "a",  type: "Int8Array",     value: [-1, 2] },
				{ name: "b",  type: "Int16Array",    value: [-300, 300] },
				{ name: "c",  type: "Int32Array",    value: [-70000, 70000] },
				{ name: "d",  type: "Int64Array",    value: [-5, 9007199254740991] },
				{ name: "e",  type: "UInt8Array",    value: [0, 255] },
				{ name: "f",  type: "UInt16Array",   value: [0, 65535] },
				{ name: "g",  type: "UInt32Array",   value: [0, 4294967295] },
				{ name: "h",  type: "UInt64Array",   value: [0, 42] },
				{ name: "i",  type: "FloatArray",    value: [0.5, -2] },
				{ name: "j",  type: "DoubleArray",   value: [0.1, -2.5] },
				{ name: "k",  type: "BooleanArray",  value: [true, false, true] },
				{ name: "l",  type: "StringArray",   value: ["", "ü€", "z"] },
				{ name: "m",  type: "DateTimeArray", value: [0, 1656107875000] },
				{ name: "n",  type: "Int32",         value: 7 }
			];
			var out = decode(encode({ timestamp: 1, metrics: metrics }));
			out.metrics.length.should.equal(metrics.length);
			out.metrics.forEach(function (m, i) {
				m.name.should.equal(metrics[i].name);
				m.type.should.equal(metrics[i].type);
				m.value.should.eql(metrics[i].value);
			});
		});

		it('type names are case-insensitive, like the scalar types', function () {
			var raw = Payload.decode(encode({ metrics: [{ name: "x", type: "int32array", value: [1] }] }));
			raw.metrics[0].datatype.should.equal(24);
		});

		it('a null array value is sent as isNull with the array datatype', function () {
			var bytes = encode({ metrics: [{ name: "x", type: "StringArray", value: null }] });
			var raw = Payload.decode(bytes);
			raw.metrics[0].datatype.should.equal(33);
			raw.metrics[0].isNull.should.equal(true);
			var out = decode(bytes);
			out.metrics[0].type.should.equal("StringArray");
			should(out.metrics[0].value).be.null();
		});

		it('handles array members inside (nested) Templates', function () {
			var payload = { metrics: [{
				name: "udt", type: "Template", value: {
					templateRef: "Outer", isDefinition: false, metrics: [
						{ name: "tags", type: "StringArray", value: ["a", "b"] },
						{ name: "inner", type: "Template", value: {
							templateRef: "Inner", isDefinition: false, metrics: [
								{ name: "n", type: "Int32", value: 1 },
								{ name: "flags", type: "BooleanArray", value: [true, false] }
							]
						} }
					]
				}
			}] };
			var out = decode(encode(payload));
			var udt = out.metrics[0].value;
			udt.metrics[0].type.should.equal("StringArray");
			udt.metrics[0].value.should.eql(["a", "b"]);
			udt.metrics[1].value.metrics[0].value.should.equal(1);
			udt.metrics[1].value.metrics[1].type.should.equal("BooleanArray");
			udt.metrics[1].value.metrics[1].value.should.eql([true, false]);
		});

		it('a Template definition with array members carries their datatypes', function () {
			var raw = Payload.decode(encode({ metrics: [{
				name: "_types_/T", type: "Template", value: {
					isDefinition: true, metrics: [{ name: "tags", type: "StringArray", value: null }]
				}
			}] }));
			raw.metrics[0].templateValue.metrics[0].datatype.should.equal(33);
		});

		it('decodes arrays produced by another implementation (raw protobuf)', function () {
			var bytes = Payload.encode(Payload.create({
				timestamp: 1,
				metrics: [{ name: "x", datatype: 24, bytesValue: Buffer.from("01000000feffffff", "hex") }]
			})).finish();
			var out = decode(bytes);
			out.metrics[0].type.should.equal("Int32Array");
			out.metrics[0].value.should.eql([1, -2]);
		});

		it('decodes an array metric sent without bytes_value (and not isNull) as []', function () {
			var bytes = Payload.encode(Payload.create({
				metrics: [{ name: "x", datatype: 33 }]
			})).finish();
			decode(bytes).metrics[0].value.should.eql([]);
		});

		it('skips a sibling Template instance that has no metrics list', function () {
			var bytes = encode({ metrics: [
				{ name: "list", type: "StringArray", value: ["a"] },
				{ name: "stub", type: "Template", value: { templateRef: "T", isDefinition: false } }
			] });
			var out = decode(bytes);
			out.metrics[0].value.should.eql(["a"]);
			out.metrics[1].type.should.equal("Template");
		});

		it('leaves decoded payloads without arrays untouched', function () {
			var p = { timestamp: 1, metrics: [{ name: "a", type: "Int32", value: 1 }] };
			decode(lib.encodePayload(p)).should.eql(lib.decodePayload(lib.encodePayload(p)));
		});

		it('leaves payloads without arrays byte-identical to the library output', function () {
			var p = { timestamp: 1, seq: 0, metrics: [{ name: "a", type: "Int32", value: 1 }, { name: "b", type: "String", value: "x" }] };
			hex(encode(p)).should.equal(hex(lib.encodePayload(p)));
		});

		it('names the metric when an element cannot be encoded', function () {
			(function () {
				encode({ metrics: [{ name: "bad", type: "UInt8Array", value: [-1] }] });
			}).should.throw(/metric 'bad'/);
		});
	});
});

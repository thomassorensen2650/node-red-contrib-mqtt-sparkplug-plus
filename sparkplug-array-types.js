/**
 * Sparkplug B 3.0 array datatypes (22 Int8Array ... 34 DateTimeArray).
 *
 * sparkplug-payload 1.0.3 (the latest release) knows these datatypes in its
 * protobuf enum but not in its codec: it encodes an array metric with
 * datatype 0 and no value, and decodes one as `{ value: null, type: undefined }`
 * (eclipse-tahu/tahu#317). Until a fixed release exists, this module patches the
 * array metrics in and out of the protobuf message around the library's own
 * encode/decode. Payloads without array metrics take the library path unchanged.
 *
 * Wire format (spec chapter 6, "Datatype Details"): every array type is carried
 * in `bytes_value` as little-endian packed values. StringArray is a sequence of
 * UTF-8 strings each terminated by 0x00. BooleanArray is a 4-byte little-endian
 * count followed by the values bit-packed, first value in the most significant
 * bit. DateTimeArray is int64 milliseconds since the epoch.
 */
"use strict";

const Long = require("long");
const ProtoRoot = require("sparkplug-payload/lib/sparkplugPayloadProto");
const Payload = ProtoRoot.org.eclipse.tahu.protobuf.Payload;

const TEMPLATE = 19;

const ARRAY_TYPE_NAMES = {
    22: "Int8Array", 23: "Int16Array", 24: "Int32Array", 25: "Int64Array",
    26: "UInt8Array", 27: "UInt16Array", 28: "UInt32Array", 29: "UInt64Array",
    30: "FloatArray", 31: "DoubleArray", 32: "BooleanArray", 33: "StringArray",
    34: "DateTimeArray"
};

const ARRAY_TYPE_CODES = {};
Object.keys(ARRAY_TYPE_NAMES).forEach(code => {
    ARRAY_TYPE_CODES[ARRAY_TYPE_NAMES[code].toUpperCase()] = Number(code);
});

/** Byte width of one element for the fixed-width array types. */
const ARRAY_WIDTHS = { 22: 1, 23: 2, 24: 4, 25: 8, 26: 1, 27: 2, 28: 4, 29: 8, 30: 4, 31: 8, 34: 8 };

/** Array datatype names, in datatype order, for the editor and the runtime type lists. */
const arrayTypeNames = Object.keys(ARRAY_TYPE_NAMES).map(code => ARRAY_TYPE_NAMES[code]);

/**
 * @param {*} type metric type as given by the user (case-insensitive, like the library)
 * @returns {number|undefined} the Sparkplug datatype code if `type` is an array type
 */
function arrayTypeCode(type) {
    return typeof type === "string" ? ARRAY_TYPE_CODES[type.toUpperCase()] : undefined;
}

function isTemplateType(type) {
    return typeof type === "string" && type.toUpperCase() === "TEMPLATE";
}

function invalidElement(v, typeName) {
    let shown;
    try { shown = typeof v === "string" ? `'${v}'` : String(v); } catch (e) { shown = typeof v; }
    return new TypeError(`${shown} is not a valid ${typeName} element`);
}

/**
 * Convert one 8/16/32-bit integer or float element to a Number. Node's
 * Buffer writers only range-check, so NaN (from null, "", "abc", ...) would
 * otherwise be written as 0 without an error. Floats also accept NaN and
 * +/-Infinity when given as numbers, since IEEE 754 can carry them.
 */
function toNumber(v, code) {
    const isFloat = code === 30 || code === 31;
    if (isFloat && typeof v === "number") {
        return v;
    }
    if (v === null || v === undefined || (typeof v === "string" && v.trim() === "")) {
        throw invalidElement(v, ARRAY_TYPE_NAMES[code]);
    }
    const n = Number(v);
    if (!Number.isFinite(n)) {
        throw invalidElement(v, ARRAY_TYPE_NAMES[code]);
    }
    return n;
}

/** BooleanArray elements: true/false, 1/0 or "true"/"false". */
function toBoolean(v) {
    if (v === true || v === 1 || v === "true") {
        return true;
    }
    if (v === false || v === 0 || v === "false") {
        return false;
    }
    throw invalidElement(v, "BooleanArray");
}

/**
 * Convert one 64-bit element to a BigInt for Buffer.write(Big)Int64LE.
 * Accepts number, BigInt, Long, a Long serialised to {low, high} (msg cloning
 * goes through JSON), a numeric string, and - for DateTimeArray - a Date or a
 * date string (a Date that went through JSON becomes an ISO string).
 */
function toBigInt(v, isDateTime) {
    const typeName = isDateTime ? "DateTimeArray" : "64-bit integer";
    if (v === null || v === undefined) {
        throw invalidElement(v, typeName);
    }
    if (typeof v === "bigint") {
        return v;
    }
    if (v instanceof Date) {
        return BigInt(v.getTime());
    }
    if (Long.isLong(v)) {
        return BigInt(v.toString());
    }
    if (v !== null && typeof v === "object" && typeof v.low === "number" && typeof v.high === "number") {
        return BigInt(Long.fromBits(v.low, v.high, !!v.unsigned).toString());
    }
    if (typeof v === "string") {
        if (/^\s*-?\d+\s*$/.test(v)) {
            return BigInt(v.trim());
        }
        if (isDateTime) {
            const ts = Date.parse(v);
            if (!isNaN(ts)) {
                return BigInt(ts);
            }
        }
        throw invalidElement(v, typeName);
    }
    const n = Number(v);
    if (!Number.isFinite(n)) {
        throw invalidElement(v, typeName);
    }
    return BigInt(Math.trunc(n));
}

/**
 * 64-bit elements decode to a Number when it is exactly representable, otherwise
 * to a Long - the same type sparkplug-payload returns for scalar 64-bit values.
 */
function fromBigInt(v, unsigned) {
    const n = Number(v);
    return Number.isSafeInteger(n) ? n : Long.fromString(v.toString(), unsigned);
}

/**
 * @param {number} code array datatype (22-34)
 * @param {Iterable} value the elements
 * @returns {Buffer} the bytes_value
 */
function encodeArray(code, value) {
    if (value === null || typeof value !== "object" || typeof value[Symbol.iterator] !== "function") {
        throw new TypeError(`${ARRAY_TYPE_NAMES[code]} value must be an array`);
    }
    const values = Array.from(value);

    if (code === 33) { // StringArray
        return Buffer.concat(values.map(s => {
            // String(null) would send the text "null"; reject it instead.
            if (s === null || s === undefined) {
                throw invalidElement(s, "StringArray");
            }
            const str = String(s);
            if (str.indexOf("\u0000") !== -1) {
                throw new TypeError("StringArray elements must not contain a NUL character");
            }
            return Buffer.concat([Buffer.from(str, "utf8"), Buffer.from([0])]);
        }));
    }

    if (code === 32) { // BooleanArray
        const buf = Buffer.alloc(4 + Math.ceil(values.length / 8));
        buf.writeUInt32LE(values.length, 0);
        values.forEach((b, i) => {
            if (toBoolean(b)) {
                buf[4 + (i >> 3)] |= 0x80 >> (i & 7);
            }
        });
        return buf;
    }

    const width = ARRAY_WIDTHS[code];
    const buf = Buffer.alloc(width * values.length);
    values.forEach((v, i) => {
        const o = i * width;
        switch (code) {
            case 22: buf.writeInt8(toNumber(v, code), o); break;
            case 23: buf.writeInt16LE(toNumber(v, code), o); break;
            case 24: buf.writeInt32LE(toNumber(v, code), o); break;
            case 25: buf.writeBigInt64LE(toBigInt(v, false), o); break;
            case 26: buf.writeUInt8(toNumber(v, code), o); break;
            case 27: buf.writeUInt16LE(toNumber(v, code), o); break;
            case 28: buf.writeUInt32LE(toNumber(v, code), o); break;
            case 29: buf.writeBigUInt64LE(toBigInt(v, false), o); break;
            case 30: buf.writeFloatLE(toNumber(v, code), o); break;
            case 31: buf.writeDoubleLE(toNumber(v, code), o); break;
            case 34: buf.writeBigInt64LE(toBigInt(v, true), o); break;
        }
    });
    return buf;
}

/**
 * @param {number} code array datatype (22-34)
 * @param {Uint8Array|Buffer|undefined} bytes the bytes_value
 * @returns {Array} the elements
 */
function decodeArray(code, bytes) {
    const buf = !bytes ? Buffer.alloc(0)
        : Buffer.isBuffer(bytes) ? bytes
        : Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);

    if (code === 33) { // StringArray
        const out = [];
        let start = 0;
        for (let i = 0; i < buf.length; i++) {
            if (buf[i] === 0) {
                out.push(buf.toString("utf8", start, i));
                start = i + 1;
            }
        }
        // Tolerate a sender that omits the final terminator.
        if (start < buf.length) {
            out.push(buf.toString("utf8", start));
        }
        return out;
    }

    if (code === 32) { // BooleanArray
        if (buf.length < 4) {
            return [];
        }
        const count = Math.min(buf.readUInt32LE(0), (buf.length - 4) * 8);
        const out = [];
        for (let i = 0; i < count; i++) {
            out.push((buf[4 + (i >> 3)] & (0x80 >> (i & 7))) !== 0);
        }
        return out;
    }

    const width = ARRAY_WIDTHS[code];
    const out = [];
    for (let o = 0; o + width <= buf.length; o += width) {
        switch (code) {
            case 22: out.push(buf.readInt8(o)); break;
            case 23: out.push(buf.readInt16LE(o)); break;
            case 24: out.push(buf.readInt32LE(o)); break;
            case 25: out.push(fromBigInt(buf.readBigInt64LE(o), false)); break;
            case 26: out.push(buf.readUInt8(o)); break;
            case 27: out.push(buf.readUInt16LE(o)); break;
            case 28: out.push(buf.readUInt32LE(o)); break;
            case 29: out.push(fromBigInt(buf.readBigUInt64LE(o), true)); break;
            case 30: out.push(buf.readFloatLE(o)); break;
            case 31: out.push(buf.readDoubleLE(o)); break;
            case 34: out.push(fromBigInt(buf.readBigInt64LE(o), false)); break;
        }
    }
    return out;
}

/** True if any metric, at any Template nesting depth, has an array type. */
function hasArrayMetrics(metrics) {
    return Array.isArray(metrics) && metrics.some(m => m && (
        arrayTypeCode(m.type) !== undefined ||
        (isTemplateType(m.type) && m.value && hasArrayMetrics(m.value.metrics))));
}

/**
 * Walk the user's metrics and the library-built protobuf metrics in parallel
 * (the library keeps them 1:1 and in order) and fill in datatype/bytes_value.
 */
function patchEncodedMetrics(protoMetrics, metrics) {
    if (!Array.isArray(protoMetrics) || !Array.isArray(metrics)) {
        return;
    }
    metrics.forEach((m, i) => {
        const p = protoMetrics[i];
        if (!m || !p) {
            return;
        }
        const code = arrayTypeCode(m.type);
        if (code !== undefined) {
            p.datatype = code;
            if (m.value !== null && m.value !== undefined) {
                try {
                    p.bytesValue = encodeArray(code, m.value);
                } catch (e) {
                    throw new Error(`metric '${m.name}': ${e.message}`);
                }
            }
        } else if (isTemplateType(m.type) && m.value && p.templateValue) {
            patchEncodedMetrics(p.templateValue.metrics, m.value.metrics);
        }
    });
}

/**
 * Encode a Sparkplug payload object, adding array-type support.
 * @param {object} payload the payload object
 * @param {function} encodePayload sparkplug-payload's encodePayload
 * @returns {Uint8Array} protobuf bytes
 */
function encodePayload(payload, encodePayload) {
    const bytes = encodePayload(payload);
    if (!hasArrayMetrics(payload.metrics)) {
        return bytes;
    }
    const proto = Payload.decode(bytes);
    patchEncodedMetrics(proto.metrics, payload.metrics);
    return Payload.encode(proto).finish();
}

/**
 * The library leaves `type` undefined for every datatype it does not know,
 * which includes all array types.
 */
function hasUnknownTypes(metrics) {
    return Array.isArray(metrics) && metrics.some(m => m && (
        m.type === undefined ||
        (m.type === "Template" && m.value && hasUnknownTypes(m.value.metrics))));
}

function patchDecodedMetrics(protoMetrics, metrics) {
    if (!Array.isArray(protoMetrics) || !Array.isArray(metrics)) {
        return;
    }
    protoMetrics.forEach((p, i) => {
        const m = metrics[i];
        if (!m || !p) {
            return;
        }
        if (ARRAY_TYPE_NAMES[p.datatype]) {
            m.type = ARRAY_TYPE_NAMES[p.datatype];
            m.value = p.isNull === true ? null : decodeArray(p.datatype, p.bytesValue);
        } else if (p.datatype === TEMPLATE && p.templateValue && m.value) {
            patchDecodedMetrics(p.templateValue.metrics, m.value.metrics);
        }
    });
}

/**
 * Decode Sparkplug protobuf bytes, adding array-type support.
 * @param {Uint8Array} bytes protobuf bytes
 * @param {function} decodePayload sparkplug-payload's decodePayload
 * @returns {object} the payload object
 */
function decodePayload(bytes, decodePayload) {
    const payload = decodePayload(bytes);
    if (hasUnknownTypes(payload.metrics)) {
        patchDecodedMetrics(Payload.decode(bytes).metrics, payload.metrics);
    }
    return payload;
}

module.exports = {
    arrayTypeNames,
    arrayTypeCode,
    encodeArray,
    decodeArray,
    encodePayload,
    decodePayload
};

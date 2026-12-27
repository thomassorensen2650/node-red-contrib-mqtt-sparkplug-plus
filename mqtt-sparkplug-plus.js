/**
 * Copyright JS Foundation and other contributors, http://js.foundation
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 **/

const { encodePayload: libEncodePayload } = require("sparkplug-payload/lib/sparkplugbpayload");
const sparkplugArrays = require("./sparkplug-array-types");
const { isDeepStrictEqual } = require("util");

module.exports = function(RED) {
    "use strict";
    var mqtt = require("mqtt");
    var spPayload = require('sparkplug-payload').get("spBv1.0");
    var { HttpsProxyAgent } = require('https-proxy-agent');
    var long = require("long");
    var pako = require('pako');
    var compressed = "SPBV1.0_COMPRESSED";
    // [tck-id-operational-behavior-data-commands-rebirth-name-aliases] When aliases are being used by an Edge Node an NBIRTH message MUST NOT include an alias for the Node Control/Rebirth metric.
    // We do not add alias to bdSeq as there has been reported issues with Ignition MQTT Engine. 
    var aliasIgnoreMetrics = ["Node Control/Rebirth", "bdSeq"];

    /**
     * Protobuf-encode a payload object. Wraps sparkplug-payload to add the
     * Sparkplug B 3.0 array datatypes, which version 1.0.3 cannot encode.
     */
    function encodePayload(payload) {
        return sparkplugArrays.encodePayload(payload, libEncodePayload);
    }

    /**
     * Try to decompress the payload if if compressed uuid is set on the payload
     * @param {object} payload
     * @returns {object} payload
     */
    function maybeDecompressPayload(payload) {
        return payload.uuid === compressed ? sparkplugDecode(decompressPayload(payload)) : payload;
    };

    /**
     * Function will compress the payload and return the compressed payload as a new object.
     * @param {object} payload The payload that should be compressed
     * @param {object} options options for the compressPayload (algorithm)
     * @throws Will throw an error if options['algorithm'] is not [DEFLATE|GZIP]
     * @returns compressed payload (payload still needs to be protobuf encoded)
     */
    function compressPayload(payload, options) {
        var algorithm = options && options['algorithm'] ? options['algorithm'].toUpperCase() : "DEFLATE";
        var resultPayload = {
            "uuid" : compressed,
            body : null,
            metrics : [ {
                "name" : "algorithm", 
                "value" : algorithm.toUpperCase(), 
                "type" : "string"
            } ]
        };
     
        switch(algorithm) {
            case "DEFLATE":
                resultPayload.body = pako.deflate(encodePayload(payload));
                break;
            case "GZIP":
                resultPayload.body = pako.gzip(encodePayload(payload));
                break;
            default:
                throw new Error("Unknown or unsupported compression algorithm " + algorithm);
        }
        return resultPayload;
    };

    /**
     * 
     * @param {object} payload the compressed payload (payload should NOT be protobuf encoded)
     * @throws Will throw an error unable to decompress
     * @returns {object} the decoded payload
     * 
     */
    function decompressPayload(payload) {
         // Inflate will auto detect compression algorithm via the header.
        return pako.inflate(payload.body);
    };

    /**
     * Sparkplug Encode Payload
     * @param {object} payload object to encode 
     * @returns a sparkplug B encoded Buffer
     */
    function sparkplugEncode(payload) {
        // return JSON.stringify(payload); // for debugging

        if (typeof payload.timestamp  === "string") {
                        
            let ts = Date.parse(payload.timestamp);
            if (!ts) {
                throw RED._("mqtt-sparkplug-plus.errors.unable-to-encode-message", { type : "", error :  "Unable to encode message, unable to encode metric timestamp for payload"});
            }
            payload.timestamp = ts;
        }
        // Sparkplug dates are always send a Unix Time
        if (payload.timestamp instanceof Date && !isNaN(payload.timestamp)) {
            payload.timestamp = payload.timestamp.getTime();
        }

        // Verify that all metrics have a type (if people copy message from e.g. MQTT.FX, then the variable is not called type)
        if (payload.hasOwnProperty("metrics")) {
            if (!Array.isArray(payload.metrics)) {
                throw RED._("mqtt-sparkplug-plus.errors.metrics-not-array");
            } else {
                payload.metrics.forEach(met => {
                    if (!met.hasOwnProperty("type")) {
                        throw RED._("mqtt-sparkplug-plus.errors.unable-to-encode-message", { type : "", error :  "Unable to encode message, all metrics must have a 'type' Attribute" });
                    }
                    // Sparkplug dates are always send a Unix Time
                    if (met.timestamp instanceof Date && !isNaN(met.timestamp)) {
                        met.timestamp = met.timestamp.getTime();
                    }

                    if (typeof met.timestamp  === "string") {
                        
                        let ts = Date.parse(met.timestamp);
                        if (!ts) {
                            throw RED._("mqtt-sparkplug-plus.errors.unable-to-encode-message", { type : "", error :  "Unable to encode message, unable to encode metric timestamp for metric " + met.name });
                        }
                        met.timestamp = ts;
                    }

                });
                
            }
        }
        return encodePayload(payload);
    }
    
    /**
     * 
     * @param {Number[]} payload Sparkplug B encoded Payload
     * @returns {Object} decoded JSON object
     */
    function sparkplugDecode(payload_) {
        let buffer = Buffer.from(payload_);
        let payload = sparkplugArrays.decodePayload(buffer, spPayload.decodePayload);
        if (long.isLong(payload.seq)) {
            payload.seq = payload.seq.toNumber();
        }
        if (long.isLong(payload.timestamp)) {
            payload.timestamp = new Date(payload.timestamp.toNumber());
        }
        if (payload.hasOwnProperty("metrics") && Array.isArray(payload.metrics)) {
            payload.metrics.forEach(m=> {
                if (long.isLong(m.timestamp)) {
                    m.timestamp = new Date(m.timestamp.toNumber());
                }
                // Sparkplug carries Int64 in an unsigned protobuf field. sparkplug-payload
                // converts it back to signed only when its own `instanceof Long` check
                // matches, and it does not: protobufjs builds the value from a different
                // copy of `long` than the one the library tests against. A negative Int64
                // then surfaces as a huge positive number (-42 as 18446744073709551574).
                // UInt64 is genuinely unsigned and is left alone.
                if (m.type === "Int64" && long.isLong(m.value) && m.value.unsigned) {
                    m.value = m.value.toSigned();
                }
            })
        }
        return payload;
    }

    function matchTopic(ts,t) {
        if (ts == "#") {
            return true;
        }
        var re = new RegExp("^"+ts.replace(/([\[\]\?\(\)\\\\$\^\*\.|])/g,"\\$1").replace(/\+/g,"[^/]+").replace(/\/#$/,"(\/.*)?")+"$");
        return re.test(t);
    }

    const nonFiniteTypes = ["FLOAT", "DOUBLE", "FLOATARRAY", "DOUBLEARRAY"];

    /**
     * Copy (part of) a metric, so that the one in the flow's message is not modified.
     *
     * The result is that of a JSON round trip, except for the values JSON cannot carry:
     * Buffers, typed arrays, Longs and BigInts are kept, and so are NaN and +/-Infinity
     * where `type` can hold them. In any other type they become null, because the encoder
     * would write them as 0.
     *
     * @param {*} v
     * @param {string} [type] Sparkplug datatype that `v` is a value of
     */
    function cloneMetric(v, type) {
        if (typeof v === "number" && !Number.isFinite(v)) {
            return nonFiniteTypes.includes(String(type).toUpperCase()) ? v : null;
        }
        if (typeof v === "bigint") {
            // The encoder writes a BigInt as 0, and a Long too if the type is not 64-bit
            if (Number.isSafeInteger(Number(v))) {
                return Number(v);
            }
            if (v < -(2n ** 63n) || v >= 2n ** 64n) {
                throw new RangeError(`${v} does not fit in 64 bits`);
            }
            return long.fromString(v.toString(), v >= 2n ** 63n);
        }
        if (v === null || typeof v !== "object" || long.isLong(v)) {
            return v;
        }
        if (Buffer.isBuffer(v)) {
            return Buffer.from(v);
        }
        if (ArrayBuffer.isView(v) && typeof v.slice === "function") {
            return v.slice();
        }
        if (typeof v.toJSON === "function") { // e.g. Date
            return v.toJSON();
        }
        if (Array.isArray(v)) {
            return v.map(e => e === undefined ? null : cloneMetric(e, type));
        }
        let copy = {};
        for (const [key, value] of Object.entries(v)) {
            if (value !== undefined && typeof value !== "function") {
                copy[key] = cloneMetric(value, key === "value" ? (v.type || type) : undefined);
            }
        }
        return copy;
    }

    // ── Report by Exception ──────────────────────────────────────────────────
    // A "report" is a snapshot of what the host was last told about a metric. For a
    // Template Instance it holds one report per member, because a DDATA message may
    // carry only some of them.

    /**
     * @param {object} metric a metric as it is about to be published
     * @returns {object} report, sharing no objects with the metric
     */
    function createReport(metric) {
        // Copied, because a flow may keep an object (e.g. a DataSet), modify it and
        // send it again. It would then be compared with itself.
        let copy = v => (v !== null && typeof v === "object") ? RED.util.cloneMessage(v) : v;
        let report = { type: metric.type, properties: copy(metric.properties) };

        if (metric.type === "Template" && metric.value && Array.isArray(metric.value.metrics)) {
            report.instance = copy({
                templateRef: metric.value.templateRef,
                version: metric.value.version,
                parameters: metric.value.parameters
            });
            report.members = new Map(metric.value.metrics.map(m => [m.name, createReport(m)]));
        } else {
            report.value = metric.value === undefined ? null : copy(metric.value);
        }
        return report;
    }

    /**
     * @returns {boolean} true if both reports are Template Instances that differ at most
     *                    in their members, so that they can be compared member by member
     */
    function isSameInstance(a, b) {
        return !!a.members && !!b.members &&
            isDeepStrictEqual([a.type, a.properties, a.instance], [b.type, b.properties, b.instance]);
    }

    /**
     * @param {object} metric metric to publish
     * @param {object} [last] what was last reported for it
     * @returns {object|null} the metric, a copy without the unchanged Template members, or
     *                        null if nothing changed
     */
    function getChangedPart(metric, last) {
        let report = createReport(metric);
        if (!last || !isSameInstance(report, last)) {
            return isDeepStrictEqual(report, last) ? null : metric;
        }
        let members = metric.value.metrics
            .map(m => getChangedPart(m, last.members.get(m.name)))
            .filter(m => m !== null);
        if (members.length === 0) {
            return null;
        }
        return Object.assign({}, metric, { value: Object.assign({}, metric.value, { metrics: members }) });
    }

    /**
     * @returns {object} `report`, plus the Template members only known from `last`
     */
    function mergeReport(last, report) {
        if (!last || !isSameInstance(report, last)) {
            return report;
        }
        let members = new Map(last.members);
        report.members.forEach((m, name) => members.set(name, mergeReport(last.members.get(name), m)));
        return Object.assign({}, report, { members: members });
    }

    function MQTTSparkplugDeviceNode(n) {
        RED.nodes.createNode(this,n);
        this.dataTypes = ["Int8", "Int16", "Int32", "Int64", "UInt8", "UInt16", "UInt32", "UInt64", "Float", "Double", "Boolean", "DateTime", "UUID", "DataSet", "Bytes", "String"]
            .concat(sparkplugArrays.arrayTypeNames, ["Unknown", "Template"]);

        this.bufferDevice = n.bufferDevice
        this.broker = n.broker;
        this.name = n.name||"Sparkplug Device";
        this.latestMetrics = {};
        this.metrics = n.metrics || {};
        this.birthMessageSend = false;
        this.birthImmediately = n.birthImmediately || false;
        this.reportByException = n.reportByException || false;
        // What the host was last told about each metric (name → report). Not the same as
        // latestMetrics, which also holds values that were received but never sent.
        this.lastReported = new Map();
        this.dcmdTopic = ""; // Used to store the topic for DCMD
        this.inflatedMetrics = {};
        this.shouldBuffer = true; // hardcoded / Devices always buffers

        /**
         * Build a Sparkplug B compliant Template Instance value object.
         *
         * @param {string}  templateName  Name of the Template Definition to instantiate
         * @param {object}  flatValues    Flat map of relative metric paths to values,
         *                               e.g. { "speed": 42, "nested/rpm": 5 }
         * @param {Array}   templates     Full list of Template Definition objects from the broker
         * @param {number}  timestamp     Unix ms timestamp to attach to each metric
         * @param {boolean} forBirth      true → include ALL definition members (nulls for missing);
         *                               false → include only members present in flatValues (partial DDATA)
         * @returns {object|null} Template instance value, or null if definition not found
         */
        this.buildTemplateInstance = function buildTemplateInstance(templateName, flatValues, templates, timestamp, forBirth) {
            var def = templates.find(function(t) { return t.name === templateName; });
            if (!def || !def.value) {
                node.error("Template definition '" + templateName + "' not found in broker templates");
                return null;
            }

            var defMetrics = def.value.metrics || [];
            var instanceMetrics = [];

            defMetrics.forEach(function(defMetric) {
                var mName = defMetric.name;
                var mType = defMetric.type;

                if (mType === "Template") {
                    // Nested template — collect sub-paths and recurse
                    var nestedTemplateRef = defMetric.templateRef || mName;
                    // filter flatValues to entries starting with "mName/"
                    var prefix = mName + "/";
                    var nestedFlat = {};
                    Object.keys(flatValues).forEach(function(k) {
                        if (k === mName || k.indexOf(prefix) === 0) {
                            var subKey = k === mName ? "" : k.slice(prefix.length);
                            nestedFlat[subKey] = flatValues[k];
                        }
                    });

                    // Only include this nested template in DDATA if at least one sub-value is present
                    if (forBirth || Object.keys(nestedFlat).length > 0) {
                        var nestedInstance = buildTemplateInstance(nestedTemplateRef, nestedFlat, templates, timestamp, forBirth);
                        if (nestedInstance) {
                            instanceMetrics.push({
                                name: mName,
                                type: "Template",
                                value: nestedInstance,
                                timestamp: timestamp
                            });
                        }
                    }
                } else {
                    var hasValue = flatValues.hasOwnProperty(mName);
                    if (forBirth || hasValue) {
                        var mValue = hasValue ? flatValues[mName] : null;
                        if (mValue == null && mType === "DataSet") {
                            mValue = { numOfColumns: 0, columns: [], types: [], rows: [] };
                        }
                        instanceMetrics.push({
                            name: mName,
                            type: mType,
                            value: mValue,
                            timestamp: timestamp
                        });
                    }
                }
            });

            // Copy parameters from definition (instances MAY include parameter values)
            var instanceParams = (def.value.parameters || []).map(function(p) {
                return Object.assign({}, p);
            });

            return {
                templateRef: templateName,
                isDefinition: false,
                version: def.value.version || "",
                metrics: instanceMetrics,
                parameters: instanceParams
            };
        };

        /**
         * Flatten a Template instance's metrics array into a flat path -> value map,
         * recursing into nested Template instances so that
         *   { name: "alarms/0_alarm", value: { metrics: [ { name: "id", value: 7 } ] } }
         * becomes
         *   { "alarms/0_alarm/id": 7 }
         *
         * Without the recursion a nested instance would be cached under its own name
         * mapped to the whole instance object, which buildTemplateInstance cannot
         * slice back apart - every nested member would rebuild as null.
         *
         * @param {Array}  metrics Instance metrics to flatten
         * @param {string} prefix  Path prefix for this level ("" at the top)
         * @param {object} out     Accumulator, also the return value
         */
        this.flattenInstanceMetrics = function flattenInstanceMetrics(metrics, prefix, out) {
            (metrics || []).forEach(function(im) {
                var path = prefix ? prefix + "/" + im.name : im.name;
                if (im.type === "Template" && im.value && Array.isArray(im.value.metrics)) {
                    flattenInstanceMetrics(im.value.metrics, path, out);
                } else {
                    out[path] = im.value;
                }
            });
            return out;
        };

        if (typeof this.birthImmediately === 'undefined') {
            this.birthImmediately = false;
        }
        if (typeof this.bufferDevice === 'undefined') {
            this.bufferDevice = false;
        }
        var node = this;

        this.emptyBuffer = async function() {
            // Stops when the session ends. The next DBIRTH continues with the rest.
            let next = () => this.birthMessageSend ? this.brokerConn.getItemFromQueue(this.name) : undefined;
            let x = next();
            while(x) { 
                // Flag copies: latestMetrics holds these same objects, and the next DBIRTH
                // would otherwise announce its current values as historical.
                x = x.map(s => Object.assign({}, s, { isHistorical: true }));
                let dMsg = this.brokerConn.createMsg(this.name, "DDATA", x, f => {});
                if (dMsg) {
                    await new Promise((resolve) => this.brokerConn.publish(dMsg, !this.shouldBuffer, resolve)); 
                }
                x = next();
            }            
        }

        /**
         * Report by Exception: drop everything the host already knows.
         *
         * lastReported is not updated here but by the returned commit function, to be
         * called once the metrics are encoded or queued. A message that fails to encode
         * must not cause its values to be seen as reported.
         *
         * @param {Array} metrics metrics to publish
         * @returns {{metrics: Array, commit: function}}
         */
        this.filterUnchanged = function(metrics) {
            if (!node.reportByException) {
                return { metrics: metrics, commit: () => {} };
            }
            // The same metric may occur more than once in a message, so each one is
            // compared with the one before it.
            let reported = new Map();
            let changed = [];
            metrics.forEach(m => {
                // Historical metrics don't affect the current value in the host.
                if (m.isHistorical) {
                    changed.push(m);
                    return;
                }
                let last = reported.get(m.name) || node.lastReported.get(m.name);
                let part = getChangedPart(m, last);
                if (part !== null) {
                    changed.push(part);
                    reported.set(m.name, mergeReport(last, createReport(part)));
                }
            });
            return { metrics: changed, commit: () => reported.forEach((r, name) => node.lastReported.set(name, r)) };
        };

        /**
         * 
         * @returns the DCMD (Device command) topic for this Devive 
         */
        this.getDCMDTopic = () => `spBv1.0/${this.brokerConn.deviceGroup}/DCMD/${this.brokerConn.eonName}/${this.name}`;
        this.subscribe_dcmd = function() {
             // Handle DCMD Messages
             let options = { qos: 0 };
    

             node.dcmdTopic = this.getDCMDTopic();
             node.brokerConn.subscribe(this.dcmdTopic,options,function(topic_,payload_,packet) {
                 try {
                    // This should never happen.
                    // Extra check to make sure that we are not handing command from old topic name. 
                    // This was a issue before V2.1.1.. Hopefully this has been fully resolved now, but keep this extra check...
                    let expectedTopic = node.getDCMDTopic()
                    if (topic_ != expectedTopic) {
                        node.error(`Topic ${payload_} does not match expected topic ${expectedTopic}.. Pleae create a Gibhub issue with description on how to reproduce`)
                        return;
                    }
                     var msg = {
                         topic : topic_,
                         payload : maybeDecompressPayload(sparkplugDecode(payload_))
                     };
 
                     if (node.brokerConn.aliasMetrics && msg.payload.hasOwnProperty("metrics")) {
                         // The alias map is keyed by device, so only this device's entries
                         // may resolve here - and the device prefix comes back off before
                         // the name is handed on.
                         let prefix = node.brokerConn.getAliasKey(node.name, "");
                         let lookup = Object.entries(node.brokerConn.metricsAliasMap).reduce(function(acc, [key, value]) {
                             if (key.startsWith(prefix)) {
                                 acc[value] = key.substring(prefix.length);
                             }
                             return acc;
                         }, {});
                         msg.payload.metrics.forEach(m=> {
                             if (long.isLong(m.alias)) {
                                 m.alias = m.alias;
                             }
                             if (lookup.hasOwnProperty(m.alias)) {
                                 m.name = lookup[m.alias]
                                 delete m.alias;
                             }
                         })                       
                     }
                     node.send(msg);
                 } catch (e) {
                     node.error(RED._("mqtt-sparkplug-plus.errors.unable-to-decode-message", {type : "DCMD", error: e.toString()}));
                 }
             }, node.id);
        }

        this.unsubscribe_dcmd = function() {
            node.brokerConn.unsubscribe(node.dcmdTopic,node.id, {});
        }

        /**
         * try to send Sparkplug DBirth Messages
         * @param {function} done Node-Red Done Function 
         * @returns {boolean} true if a DBIRTH is sent. Otherwise `done` will not be called.
         */
        this.trySendBirth = function(done) {

            var isOnline = (node.brokerConn.enableStoreForward && node.brokerConn.primaryScadaStatus === "ONLINE" && node.brokerConn.connected) ||
            (!node.brokerConn.enableStoreForward && node.brokerConn.connected);

            if (!isOnline) {
                return false;
            }

            // A DBIRTH may never precede the NBIRTH of its Edge Node. With a Primary
            // Host configured, NBIRTH is withheld until that host reports ONLINE, and
            // isOnline above does not account for that - it only tracks buffering. The
            // device would otherwise announce itself under an edge node the host has
            // never seen born.
            // Nor may it follow the NDEATH, while the connection is being closed.
            if (!node.brokerConn.nbirthSent || node.brokerConn.deathSent) {
                return false;
            }
            let readyToSend = Object.keys(this.metrics).every(m => this.latestMetrics.hasOwnProperty(m));

            // Don't send birth if no metrics. we can assume that a dynamic defintion will be send if on metrics are defined.
            let hasMetrics = Object.keys(this.metrics).length > 0;
            if (readyToSend && hasMetrics) {
                let birthMetrics = [];
                let reported = new Map();
                let templates = [];
                try { templates = node.brokerConn.getTemplates(); } catch(e) {}
                let ts = Date.now();

                for (const [key, value] of Object.entries(this.metrics)) {
                    const lv = Object.assign({}, this.latestMetrics[key]);
                    lv.name = key;  // Ensure name is always set for DBIRTH
                    let dataType = value.dataType;
                    let isNamedTemplate = (dataType !== "Template" && !node.dataTypes.includes(dataType));

                    if (isNamedTemplate) {
                        // Rebuild a FULL template instance (DBIRTH requires all members)
                        // Gather existing sub-values from the cached partial instance (if any)
                        let existingFlatVals = {};
                        if (lv.value && lv.value.metrics) {
                            node.flattenInstanceMetrics(lv.value.metrics, "", existingFlatVals);
                        }
                        let fullInstance = node.buildTemplateInstance(dataType, existingFlatVals, templates, ts, true);
                        if (fullInstance) {
                            lv.value = fullInstance;
                            lv.type = "Template";
                            lv.timestamp = ts;
                        }
                    }

                    if (value.hasOwnProperty("properties")) {
                        lv.properties = value.properties;
                    }
                    birthMetrics.push(lv);

                    if (node.reportByException && !lv.isHistorical) {
                        // Properties from the definition are only sent in the DBIRTH. They
                        // are left out, or every DDATA would seem to have removed them.
                        let own = value.hasOwnProperty("properties") ? { properties: undefined } : {};
                        reported.set(key, createReport(Object.assign({}, lv, own)));
                    }
                }
                // Same ts the metrics above were stamped with: the payload timestamp
                // then denotes when the birth was assembled rather than the instant
                // before the socket write, which is both more consistent and keeps it
                // strictly earlier than the moment a subscriber receives it.
                let bMsg = node.brokerConn.createMsg(this.name, "DBIRTH", birthMetrics, f => {}, ts);
                if(bMsg) {
                    this.lastReported = reported;
                    this.brokerConn.publish(bMsg, true, done);  // send the message
                    this.birthMessageSend = true;
                    this.emptyBuffer();
                    return true;
                }
            }
            return false;
        }

        /**
         * Send DDeath message
         * @param {function} done Node-Red Done Function 
         */
        this.sendDDeath = function(done) {
            let dMsg = node.brokerConn.createMsg(this.name, "DDEATH", [], x=>{});
            if(dMsg) {
                this.brokerConn.publish(dMsg, !this.shouldBuffer, done);  // send the message 
                this.birthMessageSend = false;
            }
        }

        this.brokerConn = RED.nodes.getNode(this.broker);
     
        if (this.brokerConn) {
            this.on("input",function(msg,send,done) {
                if (msg.hasOwnProperty("command")) {

                    // Lets always refresh subscriptions for now.
                    let resubscribeRequired = true;
                    let u = [];
                    if (resubscribeRequired) {
                        // Unsubscribe for all topic from Devices
                        for (const [key, n] of Object.entries(this.brokerConn.users)) {
                            if (typeof n.unsubscribe_dcmd === 'function') {
                                u.push(n);
                                n.unsubscribe_dcmd();
                            }
                        }
                    }

                    if (msg.command.hasOwnProperty("device")) {
                        if (msg.command.device.set_name) {
                            if (this.birthMessageSend) {
                                this.sendDDeath();
                            }
                            node.name = msg.command.device.set_name;
                            this.trySendBirth();
                        }
                        if (msg.command.device.rebirth) {
                            
                            // I Assume no-one is using SparkplugB V2.2 anymore,
                            //if (this.birthMessageSend) {
                            //    this.sendDDeath();    
                            //}
                            this.trySendBirth();
                        }
                        if (msg.command.device.death) {
                            if (this.birthMessageSend) {
                                this.sendDDeath();
                            }
                        }

                    };
                    if (msg.command.hasOwnProperty("node")) {
                        if ((msg.command.node.set_name || msg.command.node.set_group) && this.brokerConn.connected) {
                            // The will holds the old name and can only be changed by a
                            // new CONNECT. The deaths are published right away, so still
                            // under the old name, and the reconnect uses the new one.
                            this.brokerConn.reconnect();
                        }
                        if (msg.command.node.set_name) {
                            this.brokerConn.eonName = msg.command.node.set_name;
                        }
                        if (msg.command.node.set_group) {
                            this.brokerConn.deviceGroup = msg.command.node.set_group;
                        }
                        if (msg.command.node.set_server) {
                            // FIXME: Should we Disconnect here?
                            this.brokerConn.broker = msg.command.node.set_server;
                        }
                        if (msg.command.node.connect) {
                            if (!this.brokerConn.connected) {
                                this.brokerConn.manualEoNBirth = false;
                                this.brokerConn.connect();
                            }
                        }
                    }
                    // Resubscribe to MQTT topics (DCMD topic might have changed)
                    u.forEach(n => {
                        n.subscribe_dcmd();
                    });
                }

                let validPayload = msg.hasOwnProperty("payload") && typeof msg.payload === 'object' && msg.payload !== null && !Array.isArray(msg.payload);
                
                if (msg.hasOwnProperty("definition")) {
                
                    // Verify that all metric definitions are correct
                    let definitionValid = typeof msg.definition === 'object' && msg.definition !== null && !Array.isArray(msg.definition);
                    if (definitionValid) {
                        for (const [key, value] of Object.entries(msg.definition)) {
                            // Check name
                            if (false) { // TODO: Is there any requirements for the metric name?
                                this.error(`${key} is not a valid definition !!!`);
                                definitionValid = false;
                            }

                            if (!value.hasOwnProperty("dataType")) {
                                this.error(RED._("mqtt-sparkplug-plus.errors.invalid-metric-definition", { name : key, error: `datatype required` }));
                                definitionValid = false;
                            }else if (!node.dataTypes.includes(value.dataType) &&
                                      !node.brokerConn.resolveTemplateDefinition(value.dataType)) {
                                this.error(RED._("mqtt-sparkplug-plus.errors.invalid-metric-definition", { name : key, error: `Invalid datatype ${value.dataType}` }));
                                definitionValid = false;
                            }

                        }
                    }

                    if (definitionValid) {
                        this.metrics = msg.definition;

                        // Filter metrics cache to only include metrics from new definition
                        var newMetric = {}
                        for (const [key, value] of Object.entries(this.latestMetrics)) {
                            if (msg.definition.hasOwnProperty(key)) {
                                newMetric[key] = value;
                            }
                        }
                        this.latestMetrics = newMetric;

                        if (this.birthMessageSend) {
                            
                            this.sendDDeath();
                            
                            // if there are no payload, then see if we can send a new birth message with the latest 
                            // data, otherwise we'll try to send after the values have been updated
                            if (!validPayload) {
                                this.trySendBirth();
                            }
                        } 
                    }
                }
                    
                if (validPayload) {

                    if (msg.payload.hasOwnProperty("metrics") && Array.isArray(msg.payload.metrics)) {
                        let _metrics = [];

                        // ── Flat-path accumulator for template metrics ──────────────────
                        // Maps: templateMetricName → { subPath → value, ... }
                        // e.g. "motor" → { "speed": 42, "nested/rpm": 5 }
                        let templateFlatValues = {};

                        msg.payload.metrics.forEach(m => {

                            if (!m.hasOwnProperty("name")){
                                this.warn(RED._("mqtt-sparkplug-plus.errors.missing-attribute-name"));
                                return;
                            }

                            // ── Check for exact metric name match ───────────────────────
                            if (this.metrics.hasOwnProperty(m.name)) {
                                let metricDef = this.metrics[m.name];
                                let dataType = metricDef.dataType;
                                let isTemplateDef = (dataType !== "Template" && !node.dataTypes.includes(dataType));

                                if (isTemplateDef) {
                                    // This is a named-template metric received with its root name.
                                    // A caller may pass the full Template instance value directly.
                                    m = cloneMetric(m);
                                    if (!m.hasOwnProperty("timestamp")) { m.timestamp = new Date(); }
                                    if (m.timestamp instanceof Date && !isNaN(m.timestamp)) { m.timestamp = m.timestamp.getTime(); }
                                    m.type = "Template";
                                    this.latestMetrics[m.name] = m;
                                    _metrics.push(m);
                                    return;
                                }

                                // Clone every metric to make we dont modify the input metric
                                m = cloneMetric(m, dataType);

                                if (!m.hasOwnProperty("value")) {
                                    m.value = null; // the Sparkplug-payload module will create the isNull property
                                }

                                // [tck-id-payloads-name-birth-data-requirement] The timestamp MUST be included with every metric in all NBIRTH, DBIRTH, NDATA, and DDATA messages
                                if (!m.hasOwnProperty("timestamp")) {
                                    m.timestamp = new Date();
                                }
                                // Sparkplug dates are always send a Unix Time
                                if (m.timestamp instanceof Date && !isNaN(m.timestamp)) {
                                    m.timestamp = m.timestamp.getTime();
                                }

                                // Type must be send on every message per the specicications (not sure why)
                                // We already know then type, so lets append it if it not already there
                                if (!m.hasOwnProperty("type")) {
                                    m.type = dataType;
                                }

                                // Extra validation of DataSet Types
                                if (m.type == "DataSet" && m.value != null) {
                                    if (false == (m.value.hasOwnProperty("types") && Array.isArray(m.value.types))) {
                                        node.warn(RED._("mqtt-sparkplug-plus.errors.invalid-metric-data", { "name" : m.name, "error" : "Value does not contain a types array"}));
                                    }
                                    else if (false === m.value.hasOwnProperty("columns") && Array.isArray(m.value.columns)) {
                                        node.warn(RED._("mqtt-sparkplug-plus.errors.invalid-metric-data", { "name" : m.name, "error" : "Value does not contain a columns array"}));
                                    }
                                    else if (m.value.columns.length !== m.value.types.length) {
                                        node.warn(RED._("mqtt-sparkplug-plus.errors.invalid-metric-data", { "name" : m.name, "error" : "size of types and columns array does not match"}));
                                    }
                                    else if (m.value.hasOwnProperty("numOfColumns") && m.value.numOfColumns !== m.value.columns.length) {
                                        node.warn(RED._("mqtt-sparkplug-plus.errors.invalid-metric-data", { "name" : m.name, "error" : "numOfColumns does not match the size of the columns"}));
                                    }
                                    if (!m.value.hasOwnProperty("numOfColumns")) {
                                        m.value.numOfColumns = m.value.columns.length;
                                    }
                                }

                                // We dont know how long it will take or when REBIRTH will be send
                                // so always include timestamp in DBIRTH messages
                                this.latestMetrics[m.name] = m;
                                _metrics.push(m);

                            } else {
                                // ── Flat-path template sub-metric: "templateMetric/subPath" ──
                                // e.g. name = "motor/speed" where "motor" is a template-typed metric.
                                // The definition key may itself contain slashes (e.g. "site/area/dev"),
                                // so find the longest matching key in this.metrics that is a prefix of
                                // m.name followed by "/".
                                let matched = false;
                                let prefix = Object.keys(this.metrics)
                                    .filter(k => m.name.startsWith(k + "/"))
                                    .sort((a, b) => b.length - a.length)[0];
                                if (prefix !== undefined) {
                                    let subPath = m.name.slice(prefix.length + 1);
                                    let prefixDataType = this.metrics[prefix].dataType;
                                    let isPrefixTemplate = (prefixDataType !== "Template" && !node.dataTypes.includes(prefixDataType));
                                    if (isPrefixTemplate || prefixDataType === "Template") {
                                        if (!templateFlatValues.hasOwnProperty(prefix)) {
                                            templateFlatValues[prefix] = {};
                                        }
                                        // The member's type is not known here, so leave NaN as it is
                                        let value = cloneMetric(m, "Double").value;
                                        templateFlatValues[prefix][subPath] = value === undefined ? null : value;
                                        matched = true;
                                    }
                                }
                                if (!matched) {
                                    node.warn(RED._("mqtt-sparkplug-plus.errors.device-unknown-metric", m));
                                }
                            }
                        });

                        // ── Build Template Instance metrics from accumulated flat values ──
                        let ts = Date.now();
                        let templates = [];
                        try { templates = node.brokerConn.getTemplates(); } catch(e) {}

                        Object.keys(templateFlatValues).forEach(tMetricName => {
                            let dataType = this.metrics[tMetricName].dataType;
                            let incomingFlatVals = templateFlatValues[tMetricName];

                            // Build the partial instance for DDATA (only the changed sub-metrics)
                            let partialInstance = node.buildTemplateInstance(dataType, incomingFlatVals, templates, ts, false);
                            if (!partialInstance) return;

                            // Merge incoming values on top of any previously cached sub-metric values
                            // so that trySendBirth can reconstruct a complete DBIRTH after a REBIRTH.
                            let cachedFlatVals = {};
                            const cached = this.latestMetrics[tMetricName];
                            if (cached && cached.value && Array.isArray(cached.value.metrics)) {
                                node.flattenInstanceMetrics(cached.value.metrics, "", cachedFlatVals);
                            }
                            // Incoming values win over the cached ones.
                            let mergedFlatVals = Object.assign({}, cachedFlatVals, incomingFlatVals);
                            let mergedInstance = node.buildTemplateInstance(dataType, mergedFlatVals, templates, ts, false);

                            // Cache the merged state so REBIRTH produces a complete DBIRTH
                            this.latestMetrics[tMetricName] = {
                                name: tMetricName,
                                type: "Template",
                                value: mergedInstance || partialInstance,
                                timestamp: ts
                            };
                            // Publish only the partial instance (DDATA = changed sub-metrics only)
                            _metrics.push({
                                name: tMetricName,
                                type: "Template",
                                value: partialInstance,
                                timestamp: ts
                            });
                        });

                        var shouldBuffer = (this.brokerConn.enableStoreForward && this.brokerConn.primaryScadaStatus !== "ONLINE") ||
                                                (!this.brokerConn.connected && this.bufferDevice);

                        if (!shouldBuffer && !this.birthMessageSend) {    // Send DBIRTH
                            // Never filtered, a DBIRTH always includes every metric
                            if (!this.trySendBirth(done)) {
                                done(); // kept in latestMetrics for the DBIRTH
                            }
                            return;
                        }

                        let report = this.filterUnchanged(_metrics);
                        if (report.metrics.length === 0) { // Nothing (new) to tell
                            done();
                        }
                        else if (shouldBuffer) {
                            // Timestamps are required on historical metrics
                            report.metrics.forEach(m=>{
                                if (!m.timestamp) {
                                    m.timestamp = Date.now();
                                }
                            })
                            this.brokerConn.addItemToQueue(this.name, report.metrics);
                            report.commit();
                        }
                        else { // SEND DDATA
                            let dMsg = this.brokerConn.createMsg(this.name, "DDATA", report.metrics, f => {});
                            if (dMsg) {
                                report.commit();
                                this.brokerConn.publish(dMsg, !this.shouldBuffer, done); 
                            }
                        }
                    }else 
                    {
                        node.error(RED._("mqtt-sparkplug-plus.errors.device-no-metrics"));
                        done();
                    }
                } else {
                    if (!msg.hasOwnProperty("definition") && !msg.hasOwnProperty("command")) { // Its ok there are no payload if we set the metric definition 
                        node.error(RED._("mqtt-sparkplug-plus.errors.payload-type-object"));
                    }
                    done();
                }
            }); // end input

            
            //  Create "NULL" metrics if metrics should be sendt immediately
            if (this.birthImmediately) {
                this.latestMetrics = {};
                var templates = [];
                try { templates = node.brokerConn.getTemplates(); } catch(e) {}
                var ts = Date.now();
                Object.keys(this.metrics).forEach(m => {
                    var dataType = this.metrics[m].dataType;
                    if (dataType !== "Template" && !node.dataTypes.includes(dataType)) {
                        // Template name used as dataType
                        var instance = node.buildTemplateInstance(dataType, {}, templates, ts, true);
                        node.latestMetrics[m] = { value: instance, name: m, type: "Template" };
                    } else if (dataType === "Template") {
                        // Generic "Template" without a named definition — leave value null
                        node.latestMetrics[m] = { value: null, name: m, type: "Template" };
                    } else {
                        node.latestMetrics[m] = { value: null, name: m, type: dataType, timestamp: ts };
                    }
                });
            }
            node.brokerConn.register(node);
            
           this.subscribe_dcmd();
            this.on('close', function(done) {
                node.unsubscribe_dcmd();
                node.brokerConn.deregister(node, done);
            });
        } else {
            this.error(RED._("mqtt-sparkplug-plus.errors.missing-config"));
        }
    }
    RED.nodes.registerType("mqtt sparkplug device",MQTTSparkplugDeviceNode);

    function MQTTBrokerNode(n) {
        RED.nodes.createNode(this,n);

        this.name = n.name||"Sparkplug Node";
        this.deviceGroup = n.deviceGroup||"Sparkplug Devices";
        this.eonName = n.eonName||RED._("mqtt-sparkplug-plus.placeholder.eonname");
        // Configuration options passed by Node Red
        this.broker = n.broker;
        this.port = n.port;
        this.clientid = n.clientid;
        this.usetls = n.usetls;
        this.verifyservercert = n.verifyservercert;
        this.protocolVersion = n.protocolVersion;
        // MQTT 5.0 CONNECT user properties, stored as a JSON string by the editor.
        this.userProps = n.userProps;
        this.keepalive = n.keepalive;
        this.cleansession = n.cleansession;
        
        this.compressAlgorithm = n.compressAlgorithm;
        this.aliasMetrics = n.aliasMetrics;
        this.useTemplates = true;
        this.templates = n.templates||[];
        // Config node state
        this.brokerurl = "";
        this.connected = false;
        this.connecting = false;
        this.closing = false;
        // Last reported connection error, so a permanent failure is logged once
        // rather than on every reconnect attempt.
        this.lastConnectionError = null;
        this.options = {};
        this.subscriptions = {};
        this.bdSeq = -1;
        this.nbirthSent = false; // has NBIRTH been sent for the current MQTT session?
        this.deathSent = false;  // has the DDEATH/NDEATH shutdown sequence already run?
        this.seq = 0;

        this.manualEoNBirth = n.manualEoNBirth||false,

        this.maxQueueSize = 100000;

        // Get information about store forward
        this.enableStoreForward = n.enableStoreForward || false;
        this.primaryScada = n.primaryScada || "";

        // This will be set by primary SCADA and written via MQTT (OFFLINE or ONLINE)
        this.primaryScadaStatus = "OFFLINE";

        // Queue to store events while primary scada offline
        this.queue = this.context().get("queue");
        if (!this.queue){
            this.queue = {};
            this.context().set("queue", this.queue);
        }

        this.addItemToQueue = function(queueName, item) {
            if (!this.queue.hasOwnProperty(queueName)){
                this.queue[queueName] = [];
            }
            let q = this.queue[queueName];
            if (q.length === node.maxQueueSize) {
                q.shift();
            }else if (q.length  === node.maxQueueSize-1) {
                node.warn(RED._("mqtt-sparkplug-plus.errors.buffer-full"));
            }
            q.push(item);
            this.context().set("queue", this.queue);
        }

        this.getItemFromQueue = function(queueName) {
            let item = this.queue.hasOwnProperty(queueName) ? this.queue[queueName].shift() : undefined;
            this.context().set("queue", this.queue);
            return item;
        }

        this.emptyDDataBuffer = async function() {
            let x = this.getItemFromQueue("ddata");
            while(x) { 
                await new Promise((resolve) => this.publish(x, !this.shouldBuffer, resolve)); 
                x = this.getItemFromQueue("ddata");
            }
        }

        this.setConnectionState = function(node, state) {
        
            switch(state) {
                case "CONNECTED":
                    node.status({fill:"green",shape:"dot",text:"node-red:common.status.connected"});
                    break;
                case "DISCONNECTED":
                    node.status({fill:"red",shape:"ring",text:"node-red:common.status.disconnected"});
                    break;
                case "RECONNECTING":
                    node.status({fill:"yellow",shape:"ring",text:"node-red:common.status.connecting"});
                    break;
                case "WAITING_PRIMARY_HOST": // Broker connected, host not ONLINE yet
                    node.status({fill:"blue",shape:"ring",text:"waiting for primary host"});
                    break;
                case "BUFFERING": // As above, and queueing data meanwhile
                    node.status({fill:"blue",shape:"dot",text:"buffering - primary host offline"});
                    break;
                case "WAITING_CONNECT": // Online´
                    node.status({fill:"gray",shape:"dot",text:"awaiting connect command"});
                    break;
                default:
                    node.status({fill:"gray",shape:"dot",text:state}); // Unknown State
            }
        };

        /**
         * Connection state for a registered node.
         *
         * The Primary Host condition drives this on its own: a configured host
         * withholds NBIRTH whether or not store-and-forward is enabled, so the wait
         * has to be visible either way. Buffering only decides *which* waiting state
         * is shown.
         *
         * @param {object} user a node registered against this broker
         * @returns {string} state for setConnectionState
         */
        this.userConnectionState = function(user) {
            if (node.primaryScada && node.primaryScadaStatus === "OFFLINE") {
                return (node.enableStoreForward && user.shouldBuffer === true)
                    ? "BUFFERING"
                    : "WAITING_PRIMARY_HOST";
            }
            return "CONNECTED";
        };

        /**
         * @returns the next sequence number for the payload
         */
        this.nextSeq = function() {
            if (this.seq > 255) {
                this.seq = 0;
            }
            return this.seq++;
        };

        /**
         * bdSeq is kept in *global* context rather than this node's own: Node-RED
         * clears a config node's context on redeploy, so a counter kept there
         * restarts at 0 and the host sees two sessions claiming the same bdSeq.
         * The key is per node, so several broker nodes never share one counter.
         *
         * Surviving a process restart additionally needs contextStorage configured
         * in settings.js. Without it this is memory-only, which is no worse than
         * before.
         *
         * @returns the next birth sequence number
         */
        this.bdSeqContextKey = "sparkplugBdSeq_" + this.id;
        this.nextBdseq = function() {
            // Not `||`: that would swallow a stored 0 as well as "never set".
            let stored = node.context().global.get(node.bdSeqContextKey);
            let bdSeq = stored === undefined ? -1 : stored;

            // [tck-id-message-flow-edge-node-birth-publish-will-message-payload-bdSeq]
            // bdSeq is 0-255 inclusive, so 255 is followed by 0. Comparing against
            // 255 rather than 256 is what keeps it in range - the previous `> 255`
            // let the counter reach 256 before wrapping.
            bdSeq = bdSeq >= 255 ? 0 : bdSeq + 1;

            node.context().global.set(node.bdSeqContextKey, bdSeq);
            node.bdSeq = bdSeq;
            return bdSeq;
        };


        /**
         * Create a sparkplug b complient message
         * @param {string} deviceName the name of the device (leave blank for EoN messages)
         * @param {string} msgType the message type (DBIRTH, DDATA) 
         * @param {*} metrics The metrics to include in the payload
         * @returns a encoded sparkplug B message
         */
        /**
         * @param {number} [timestamp] payload timestamp, defaulting to now. Callers that
         *                 already stamped their metrics should pass the same value, so
         *                 the payload and its metrics agree rather than differing by
         *                 however long the metric building took.
         */
        this.createMsg = function(deviceName, msgType, metrics, done, timestamp) {
            let that = this;
            let topic = deviceName ? `spBv1.0/${this.deviceGroup}/${msgType}/${this.eonName}/${deviceName}` :
                                     `spBv1.0/${this.deviceGroup}/${msgType}/${this.eonName}`;
            let msg = {
                topic : topic,
                payload : {
                    timestamp : timestamp || new Date().getTime(),
                    metrics : metrics
                }
            };

            //[tck-id-topics-ndeath-seq] The NDEATH message MUST NOT include a sequence number.
            if (msgType != "NDEATH") {
                msg.payload.seq = that.nextSeq(); 
            }

            if (node.aliasMetrics) {
                msg.payload.metrics = node.addAliasMetrics(msgType, msg.payload.metrics, deviceName);
            }
            try {
                if (node.compressAlgorithm) {
                    msg.payload =  compressPayload(msg.payload, { algorithm : node.compressAlgorithm});
                }
            }catch (e) {
                that.warn(RED._("mqtt-sparkplug-plus.errors.unable-to-encode-message", {type : msgType, error: e.toString()}));
                done(e);
            }

            try {
                msg.payload = sparkplugEncode(msg.payload); 
            }catch (e) {
                that.error(RED._("mqtt-sparkplug-plus.errors.unable-to-encode-message", {type : msgType, error: e.toString()}));
                done(e);
                return null;
            }
            return msg;   
        };
        this.nextMetricAlias = 0;
        this.metricsAliasMap = {};

        /**
         * Key a metric in the alias map. Keyed by device, because the same metric
         * name on two devices is two distinct metrics of this Edge Node. The Edge
         * Node's own metrics use an empty device name.
         */
        this.getAliasKey = function(deviceName, metricName) {
            return (deviceName || "") + "/" + metricName;
        };

        /**
         * Convert metric names to metric aliases.
         * This method expect that the metrics attribute name exists
         */
        this.addAliasMetrics = function(msgType, metrics, deviceName) {
            return metrics.map(metric => {

                // [tck-id-operational-behavior-data-commands-rebirth-name-aliases] When aliases are being used by an Edge Node an NBIRTH message MUST NOT include an alias for the Node Control/Rebirth metric.
                if (aliasIgnoreMetrics.includes(metric.name)) {
                    return metric;
                }

                // [tck-id-payloads-alias-uniqueness] The alias MUST be unique across this
                // Edge Node's entire set of metrics. Keying on the metric name alone gave
                // two devices sharing a name the same alias.
                let aliasKey = node.getAliasKey(deviceName, metric.name);

                // Update the alias map if necessary
                if (!node.metricsAliasMap.hasOwnProperty(aliasKey)) {
                    node.metricsAliasMap[aliasKey] = ++node.nextMetricAlias;
                }

                metric.alias = node.metricsAliasMap[aliasKey];
                // Remove the name property if the message type is not NBIRTH or DBIRTH
                if (msgType != "NBIRTH" && msgType != "DBIRTH") {
                    delete metric.name;
                }
                return metric;
            });
        }

        this.getTemplates = function() {
            var _result = this.templates.map(m => typeof m === "string" ? JSON.parse(m) : m);

            var byName = {};
            _result.forEach(function(tpl) {
                if (tpl && tpl.name) {
                    byName[tpl.name] = tpl;
                }
            });

            // The Sparkplug encoder dereferences a metric's value, so members that a
            // definition leaves empty must be given an encodable placeholder:
            // a DataSet needs an empty table, and a Template-typed member needs an
            // instance stub carrying the referenced definition's member list (so the
            // NBIRTH still describes the nested structure).
            var backfill = function backfill(metrics, stack) {
                (metrics || []).forEach(function(met) {
                    // The config UI stores a nested template member as
                    // { type: "<TemplateName>" }, while Sparkplug expresses it as
                    // { type: "Template", templateRef: "<TemplateName>" }. Normalise the
                    // UI form, otherwise the encoder drops the member's datatype and
                    // buildTemplateInstance treats it as a scalar.
                    if (met.type && met.type !== "Template" && byName[met.type]) {
                        met.templateRef = met.templateRef || met.type;
                        met.type = "Template";
                    }

                    if (met.type === "DataSet" && met.value == null) {
                        met.value = { numOfColumns: 0, columns: [], types: [], rows: [] };
                    }
                    else if (met.type === "Template" && met.value == null) {
                        var refName = met.templateRef || met.name;
                        var refDef = byName[refName];
                        var nestedMetrics = [];
                        // stack guards against a definition that references itself.
                        if (refDef && refDef.value && Array.isArray(refDef.value.metrics) &&
                            stack.indexOf(refName) === -1) {
                            nestedMetrics = JSON.parse(JSON.stringify(refDef.value.metrics));
                            backfill(nestedMetrics, stack.concat([refName]));
                        }
                        met.value = {
                            templateRef : refName,
                            isDefinition : false,
                            version : (refDef && refDef.value && refDef.value.version) || "",
                            metrics : nestedMetrics,
                            parameters : (refDef && refDef.value && refDef.value.parameters) || []
                        };
                    }
                });
            };

            _result.forEach(function(tpl) {
                if (tpl.value && Array.isArray(tpl.value.metrics)) {
                    backfill(tpl.value.metrics, [tpl.name]);
                }
            });
            return _result;
        }

        /**
         * Find a Template Definition by name.
         * @param {string} name Template definition name
         * @returns {object|null} The template definition object or null if not found
         */
        this.resolveTemplateDefinition = function(name) {
            try {
                return this.getTemplates().find(t => t.name === name) || null;
            } catch(e) {
                return null;
            }
        }

        /**
         * 
         * @returns node death payload and topic
         */
        this.getDeathPayload = function() {
            let metric = [ {
                    name : "bdSeq", 
                    value : this.bdSeq, 
                    type : "int64"
                }];
            return node.createMsg("", "NDEATH", metric,  x=>{});
        };

        /**
         * Send NBirth Message
         *
         * [tck-id-topics-nbirth-bdseq-increment] The bdSeq number MUST increment by
         * one on every new MQTT CONNECT. bdSeq only advances when we connect, so
         * sending more than one NBIRTH per session would repeat a bdSeq value. A
         * repeat STATE ONLINE (a retained replay after re-subscribing, say) used to
         * do exactly that. Birth once per session unless explicitly forced.
         *
         * @param {boolean} force send even if this session has already birthed.
         *                        Required for a Rebirth NCMD, which by definition
         *                        re-births an established session.
         */
        this.sendBirth = function(force) {

            if (this.nbirthSent === true && force !== true) {
                return;
            }
            if (this.deathSent) { // closing the connection, the next session will birth
                return;
            }
            this.nbirthSent = true;

            this.seq = 0;
            var birthMessageMetrics = []
            
            if (node.useTemplates) {
                try {
                    birthMessageMetrics = this.getTemplates();
                } catch (e) {
                    node.error(RED._("mqtt-sparkplug-plus.errors.unable-to-deserialize-templates", {error: e.toString()}));
                }
            }            
            let ts = Date.now();
            // [tck-id-payloads-name-birth-data-requirement] Every metric in a birth
            // message carries a timestamp. Template definitions come straight from the
            // configuration and have none of their own.
            birthMessageMetrics.forEach(m => {
                if (!m.timestamp) {
                    m.timestamp = ts;
                }
            });
            birthMessageMetrics = birthMessageMetrics.concat([
                {
                    "name" : "Node Control/Rebirth",
                    "type" : "Boolean",
                    "value": false,
                    "timestamp": ts
                },
                {
                    "name" : "bdSeq",
                    "type" : "int64",
                    "value": this.bdSeq,
                    "timestamp": ts
                }]);
            var nbirth = node.createMsg("", "NBIRTH", birthMessageMetrics, x=>{});
            if (nbirth) {
                node.publish(nbirth);
                for (var id in node.users) {
                    if (node.users.hasOwnProperty(id) && node.users[id].trySendBirth) {
                        node.users[id].birthMessageSend = false;
                        node.users[id].trySendBirth(x=>{});
                    }
                }
            }
           
        }

        if (this.credentials) {
            this.username = this.credentials.user;
            this.password = this.credentials.password;
        }

        // If the config node is missing certain options (it was probably deployed prior to an update to the node code),
        // select/generate sensible options for the new fields
        if (typeof this.usetls === 'undefined') {
            this.usetls = false;
        }
        if (typeof this.verifyservercert === 'undefined') {
            this.verifyservercert = false;
        }
        if (typeof this.keepalive === 'undefined') {
            this.keepalive = 60;
        } else if (typeof this.keepalive === 'string') {
            this.keepalive = Number(this.keepalive);
        }
        if (typeof this.cleansession === 'undefined') {
            this.cleansession = true;
        }

        var prox, noprox;
        if (process.env.http_proxy) { prox = process.env.http_proxy; }
        if (process.env.HTTP_PROXY) { prox = process.env.HTTP_PROXY; }
        if (process.env.no_proxy) { noprox = process.env.no_proxy.split(","); }
        if (process.env.NO_PROXY) { noprox = process.env.NO_PROXY.split(","); }

        // Create the URL to pass in to the MQTT.js library
        if (this.brokerurl === "") {
            // if the broker may be ws:// or wss:// or even tcp://
            if (this.broker.indexOf("://") > -1) {
                this.brokerurl = this.broker;
                // Only for ws or wss, check if proxy env var for additional configuration
                if (this.brokerurl.indexOf("wss://") > -1 || this.brokerurl.indexOf("ws://") > -1 ) {
                    // check if proxy is set in env
                    var noproxy;
                    if (noprox) {
                        for (var i = 0; i < noprox.length; i += 1) {
                            if (this.brokerurl.indexOf(noprox[i].trim()) !== -1) { noproxy=true; }
                        }
                    }
                    if (prox && !noproxy) {
                        // Set Agent for wsOption in MQTT. It takes a full URL, but the
                        // variables are often set to just host:port.
                        var agent = new HttpsProxyAgent(prox.indexOf("://") === -1 ? "http://" + prox : prox);
                        this.options.wsOptions = {
                            agent: agent
                        }
                    }
                }
            } else {
                // construct the std mqtt:// url
                if (this.usetls) {
                    this.brokerurl="mqtts://";
                } else {
                    this.brokerurl="mqtt://";
                }
                if (this.broker !== "") {
                    //Check for an IPv6 address
                    if (/(?:^|(?<=\s))(([0-9a-fA-F]{1,4}:){7,7}[0-9a-fA-F]{1,4}|([0-9a-fA-F]{1,4}:){1,7}:|([0-9a-fA-F]{1,4}:){1,6}:[0-9a-fA-F]{1,4}|([0-9a-fA-F]{1,4}:){1,5}(:[0-9a-fA-F]{1,4}){1,2}|([0-9a-fA-F]{1,4}:){1,4}(:[0-9a-fA-F]{1,4}){1,3}|([0-9a-fA-F]{1,4}:){1,3}(:[0-9a-fA-F]{1,4}){1,4}|([0-9a-fA-F]{1,4}:){1,2}(:[0-9a-fA-F]{1,4}){1,5}|[0-9a-fA-F]{1,4}:((:[0-9a-fA-F]{1,4}){1,6})|:((:[0-9a-fA-F]{1,4}){1,7}|:)|fe80:(:[0-9a-fA-F]{0,4}){0,4}%[0-9a-zA-Z]{1,}|::(ffff(:0{1,4}){0,1}:){0,1}((25[0-5]|(2[0-4]|1{0,1}[0-9]){0,1}[0-9])\.){3,3}(25[0-5]|(2[0-4]|1{0,1}[0-9]){0,1}[0-9])|([0-9a-fA-F]{1,4}:){1,4}:((25[0-5]|(2[0-4]|1{0,1}[0-9]){0,1}[0-9])\.){3,3}(25[0-5]|(2[0-4]|1{0,1}[0-9]){0,1}[0-9]))(?=\s|$)/.test(this.broker)) {
                        this.brokerurl = this.brokerurl+"["+this.broker+"]:";
                    } else {
                        this.brokerurl = this.brokerurl+this.broker+":";
                    }
                    // port now defaults to 1883 if unset.
                    if (!this.port){
                        this.brokerurl = this.brokerurl+"1883";
                    } else {
                        this.brokerurl = this.brokerurl+this.port;
                    }
                } else {
                    this.brokerurl = this.brokerurl+"localhost:1883";
                }
            }
        }

        // Build options for passing to the MQTT.js API
        this.options.clientId = this.clientid || 'mqtt_' + RED.util.generateId();
        this.options.username = this.username;
        this.options.password = this.password;
        this.options.keepalive = this.keepalive;
        // [tck-id-principles-persistence-clean-session-311] and
        // [tck-id-principles-persistence-clean-session-50] An Edge Node MUST connect
        // with Clean Session (3.1.1) / Clean Start (5.0) set true. This is not a
        // preference: a session that outlives the connection lets the broker replay
        // data from a dead session after the next NBIRTH. The editor does not offer
        // the choice, and a flow hand-edited or imported with cleansession false is
        // overridden here rather than allowed to produce a non-conformant Edge Node.
        this.options.clean = true;

        // Previously read from the config but never passed on, so every connection was
        // MQTT 3.1.1 whatever the node said. Sparkplug B permits only 3.1.1 and 5.0,
        // so anything else - including MQTT 3.1, which the core Node-RED MQTT node
        // does offer - is treated as 3.1.1.
        this.options.protocolVersion = parseInt(this.protocolVersion, 10) === 5 ? 5 : 4;

        if (this.options.protocolVersion === 5) {
            // The 5.0 half of the clean-session requirement above.
            this.options.properties = Object.assign({}, this.options.properties, {
                sessionExpiryInterval: 0
            });

            // CONNECT user properties, MQTT 5.0 only. The editor stores them as JSON.
            let userProps = this.userProps;
            if (typeof userProps === "string" && userProps.trim()) {
                try {
                    userProps = JSON.parse(userProps);
                } catch (e) {
                    this.warn(RED._("mqtt-sparkplug-plus.errors.invalid-user-properties", { error: e.toString() }));
                    userProps = null;
                }
            }
            if (userProps && typeof userProps === "object" && Object.keys(userProps).length) {
                this.options.properties.userProperties = userProps;
            }
        }
        this.options.reconnectPeriod = RED.settings.mqttReconnectTime||5000;
        // MQTT.js queues QoS 0 publishes while offline and flushes them after the
        // reconnect - that is, after the new NBIRTH has reset seq to 0 - so the host
        // sees the sequence jump backwards and asks for a rebirth. Replaying buffered
        // data is store-and-forward's job, and it replays with current sequence numbers.
        this.options.queueQoSZero = false;
     
        if (this.usetls && n.tls) {
            var tlsNode = RED.nodes.getNode(n.tls);
            if (tlsNode) {
                tlsNode.addTLSOptions(this.options);
            }
        }

        // If there's no rejectUnauthorized already, then this could be an
        // old config where this option was provided on the broker node and
        // not the tls node
        if (typeof this.options.rejectUnauthorized === 'undefined') {
            this.options.rejectUnauthorized = (this.verifyservercert == "true" || this.verifyservercert === true);
        }
        
        
        // Define functions called by MQTT Devices
        var node = this;
        this.users = {};

        /**
         * Register a mqttNode to. This will ensure that this object can communcate with
         * clients (e.g for REBIRTH commands)
         * @param {object} mqttNode 
         */
        this.register = function(mqttNode) {
            
            node.users[mqttNode.id] = mqttNode;
            // Via userConnectionState, so a node registering while the Primary Host
            // is still OFFLINE reports the wait rather than a bare "connected".
            let state = node.manualEoNBirth ? "WAITING_CONNECT"
                      : node.connected ? node.userConnectionState(mqttNode)
                      : "DISCONNECTED";
            
            node.setConnectionState(mqttNode, state);
            if (Object.keys(node.users).length === 1) {
                node.connect();
            }
        };

        /**
         * The session is over, so no device is born any more. Without this they would
         * send DDATA after the NDEATH, or before the NBIRTH of the next session.
         */
        this.resetDeviceBirths = function() {
            Object.values(node.users).forEach(user => {
                if (user.birthMessageSend) {
                    user.birthMessageSend = false;
                }
            });
        };

        /**
         * Send the DDEATH of a node that is about to go away, if it is a born device.
         * @param {object} user a node registered against this broker
         */
        this.sendDeviceDeath = function(user) {
            if (typeof user.sendDDeath === 'function' && user.birthMessageSend) {
                try {
                    user.sendDDeath();
                } catch (e) {
                    // Best effort - a failed DDEATH must not stop the NDEATH.
                    node.warn(`Unable to send DDEATH on shutdown: ${e.toString()}`);
                }
            }
        };

        /**
         * Publish the DDEATH/NDEATH sequence, then disconnect cleanly.
         *
         * [tck-id-payloads-ndeath-will-message-publisher-disconnect-mqtt311] The NDEATH
         * MUST be published before the DISCONNECT packet. A *clean* DISCONNECT also
         * suppresses the Last Will, so unless we publish the NDEATH explicitly here no
         * NDEATH is ever seen at all.
         *
         * Both shutdown paths funnel through this - deregister() when the last user
         * leaves, and the broker node's own 'close' handler - because which of them
         * runs first depends on how Node-RED happens to order node shutdown. Hence the
         * deathSent guard: whichever arrives first does the work, the other is a no-op.
         *
         * The DDEATHs of all devices still registered are sent here, so that DDEATH
         * always precedes NDEATH no matter what order the nodes are closed in. A device
         * that is closed before the broker has already sent its own, see deregister().
         *
         * @param {function} [done] optional completion callback
         */
        this.sendDeathsAndDisconnect = function(done) {
            let finished = function() {
                if (typeof done === 'function') {
                    done();
                }
            };

            if (node.deathSent || !node.client) {
                return finished();
            }
            node.deathSent = true;

            if (!node.client.connected) {
                node.client.end();
                // Neither 'connect' nor 'close' clears this for a client that never got
                // a connection, and connect() does nothing while it is set.
                node.connecting = false;
                return finished();
            }

            Object.values(node.users).forEach(node.sendDeviceDeath);

            node.publish(node.getDeathPayload(), false, function(err) {
                // [tck-id-payloads-ndeath-will-message-publisher-disconnect-mqtt50] With
                // MQTT 5.0 a plain DISCONNECT tells the broker to discard the will;
                // reason code 0x04 ("Disconnect with Will Message") asks it to publish
                // the will too. MQTT 3.1.1 has no reason codes.
                let disconnectOptions = node.options.protocolVersion === 5 ? { reasonCode: 4 } : {};

                // [tck-id-operational-behavior-edge-node-intentional-disconnect-packet]
                // force MUST be false so mqtt.js emits a DISCONNECT packet; end(true)
                // destroys the socket without sending one.
                node.client.end(false, disconnectOptions, function() {
                    // end(false) defers 'close' past the NDEATH round-trip, so clear
                    // the connection flags here rather than waiting for that event.
                    node.connected = false;
                    node.connecting = false;
                    finished();
                });
            });
        };

        /**
         * End the session, with its DDEATHs and NDEATH, and start a new one.
         */
        this.reconnect = function() {
            node.sendDeathsAndDisconnect(function() {
                // Deferred, so that a caller can change the name after calling this
                setImmediate(function() {
                    if (!node.closing && Object.keys(node.users).length > 0) {
                        node.connect();
                    }
                });
            });
        };

        /**
         * Deregister a client
         * @param {object} mqttNode 
         * @param {function} done 
         * @returns void
         */
        this.deregister = function(mqttNode,done) {
            // done is optional - callers such as the test helper and the node's own
            // close handler may omit it, so never call it unguarded.
            let finished = function() {
                if (typeof done === 'function') {
                    done();
                }
            };
            // The connection stays up when other nodes use it, e.g. when only this device
            // is redeployed or deleted, so there may be no NDEATH to tell the host.
            if (node.connected && !node.deathSent) {
                node.sendDeviceDeath(mqttNode);
            }
            delete node.users[mqttNode.id];
            if (node.closing) {
                return finished();
            }
            if (Object.keys(node.users).length === 0) {
                node.sendDeathsAndDisconnect(function() {
                    // A register() arriving while we were disconnecting would have hit
                    // connect()'s `!connected && !connecting` early-return and left the
                    // node down for good, so re-drive it here.
                    if (Object.keys(node.users).length > 0) {
                        node.connect();
                    }
                    finished();
                });
                return;
            }
            finished();
        };

        /**
         * Take the next bdSeq and register the matching NDEATH as the will for the
         * next CONNECT packet.
         *
         * Called for every CONNECT, not just the deliberate ones: MQTT.js reconnects
         * on its own, and builds that CONNECT from the options it is holding. Without
         * this, every session after the first would re-use the will - and therefore
         * the bdSeq - of the original connection.
         */
        this.registerNextWill = function() {
            node.nextBdseq();

            let will = node.getDeathPayload();
            if (will) {
                // [tck-id-message-flow-edge-node-birth-publish-will-message-qos] QoS MUST
                // be 1, or the broker is free to drop the NDEATH.
                // [tck-id-message-flow-edge-node-birth-publish-will-message-will-retained]
                // The retained flag MUST be false.
                will.qos = 1;
                will.retain = false;
            }
            node.options.will = will;

            // mqtt.connect() copies the options, so a live client holds its own copy -
            // and that copy is what its next CONNECT packet is built from.
            if (node.client) {
                node.client.options.will = will;
            }
        };

        /**
         * Connect to the MQTT Broker
         */
        this.connect = function () {
            if (node.manualEoNBirth === true) {
                return;
            }
            // A client that lost its connection keeps trying by itself. A second one with
            // the same client id would only make them disconnect each other, forever.
            let isRetrying = node.client && !node.client.disconnecting;
            if (!node.connected && !node.connecting && !isRetrying) {
                node.connecting = true;
                try {
                    this.registerNextWill();
                    node.nbirthSent = false; // new session -> NBIRTH is due again
                    node.deathSent = false;  // ...and its deaths are due again on close
                    node.serverProperties = {};
                    let client = node.client = mqtt.connect(node.brokerurl ,node.options);
                    node.client.setMaxListeners(0);
                    // Register successful connect or reconnect handler
                    node.client.on('connect', function (connack) {
                        node.connecting = false;
                        node.connected = true;
                        // What the Primary Host said before the connection was lost may no
                        // longer be true. Its retained STATE message follows shortly.
                        node.primaryScadaStatus = "OFFLINE";
                        // A failure after a good connection is news again, even if it
                        // happens to be the same error as last time.
                        node.lastConnectionError = null;
                        node.log(RED._("mqtt-sparkplug-plus.state.connected",{broker:(node.clientid?node.clientid+"@":"")+node.brokerurl}));
                        for (var id in node.users) {
                            if (node.users.hasOwnProperty(id)) {
                                node.setConnectionState(node.users[id], node.userConnectionState(node.users[id]));
                            }
                        }

                        // Not sure if connect will be called after a reconnect?? Need to check and delete if not needed
                        // Remove any existing listeners before resubscribing to avoid duplicates in the event of a re-connection
                        node.client.removeAllListeners('message');

                        // The node may have been renamed since the last connection
                        let ncmdTopic = `spBv1.0/${node.deviceGroup}/NCMD/${node.eonName}`;
                        if (node.ncmdTopic && node.ncmdTopic !== ncmdTopic) {
                            node.unsubscribe(node.ncmdTopic);
                        }
                        node.ncmdTopic = ncmdTopic;

                        // Re-subscribe to stored topics
                        for (var s in node.subscriptions) {
                            if (node.subscriptions.hasOwnProperty(s)) {
                                let topic = s;
                                let qos = 0;
                                let _options = {};
                                for (var r in node.subscriptions[s]) {
                                    if (node.subscriptions[s].hasOwnProperty(r)) {
                                        qos = Math.max(qos,node.subscriptions[s][r].qos);
                                        _options = node.subscriptions[s][r].options;
                                        node.client.on('message',node.subscriptions[s][r].handler);
                                    }
                                }
                                _options.qos = _options.qos || qos;
                                node.client.subscribe(topic, _options);
                            }
                        }

                        // Subscribe to NCMDs
                        let options = { qos: 0 };
                        node.subscribe(node.ncmdTopic,options,function(topic_,payload_,packet) {
                            node.handleNCMD(payload_);
                        });
 
                        // Subscribe to Primary SCADA status if primaryScada is configured.
                        // [tck-id-message-flow-edge-node-birth-publish-phid-wait] A
                        // configured Primary Host means this node MUST withhold NBIRTH
                        // until that host publishes ONLINE - independently of
                        // store-and-forward, which only governs buffering.
                        if (node.primaryScada) {
                            node.log(`Primary Host "${node.primaryScada}" configured: withholding NBIRTH until it publishes an ONLINE STATE message.`);
                            let options = { qos: 0 };

                            // SPb 2.0 Support
                            let primaryScadaTopic = `STATE/${node.primaryScada}`;
                            node.subscribe(primaryScadaTopic,options,function(topic_,payload_,packet) {
                                let status = payload_.toString();
                                node.primaryScadaStatus = status;

                                if (node.primaryScadaStatus === "ONLINE") {
                                   node.sendBirth();
                                   node.emptyDDataBuffer();
                                }
                                for (var id in node.users) {
                                    if (node.users.hasOwnProperty(id)) {
                                        node.setConnectionState(node.users[id], node.userConnectionState(node.users[id]));
                                        //if (node.primaryScadaStatus == "ONLINE" && typeof node.users[id].trySendBirth === 'function') {
                                         //   node.users[id].trySendBirth();
                                        //}
                                    }
                                }
                            });

                            // SPb 3.0 Support
                            let primaryScadaTopicv3 = `spBv1.0/STATE/${node.primaryScada}`;
                            node.subscribe(primaryScadaTopicv3,options,function(topic_,payload_,packet) {
                                let payload = payload_.toString();

                                try {
                                    var pss = JSON.parse(payload);
                                    var wasOnline = node.primaryScadaStatus === "ONLINE";
                                    var incomingStatus = pss.hasOwnProperty("online") ? (pss.online ? "ONLINE" : "OFFLINE") : "OFFLINE";
                                    var hasTs = pss.hasOwnProperty("timestamp") && typeof pss.timestamp === 'number';
                                    // Only update status/timestamp for non-stale messages
                                    var isStale = hasTs && typeof node.lastPhidTimestamp !== 'undefined' && pss.timestamp < node.lastPhidTimestamp;
                                    if (!isStale) {
                                        node.primaryScadaStatus = incomingStatus;
                                        if (hasTs) node.lastPhidTimestamp = pss.timestamp;
                                    }
                                } catch{
                                    node.warn("Invalid Primary SCADA State:" + payload)
                                    node.primaryScadaStatus = "OFFLINE";
                                }
                                if (node.primaryScadaStatus === "ONLINE") {
                                    node.sendBirth();
                                    node.emptyDDataBuffer();
                                 } else if (wasOnline && node.primaryScadaStatus === "OFFLINE" && typeof pss !== 'undefined') {
                                    // Patch: publish NDEATH when Primary Host goes offline
                                    // Status was only updated if !isStale (handled above), so no need to re-check timestamp here.
                                    var deathPayload = node.getDeathPayload();
                                    if (deathPayload && !node.deathSent && node.client && node.client.connected) {
                                        node.deathSent = true;
                                        node.resetDeviceBirths();
                                        node.publish(deathPayload, false, function(err) {
                                            node.client.end(false, {}, function() {
                                                node.connected = false;
                                                // Not if we are being shut down meanwhile
                                                if (!node.closing && Object.keys(node.users).length > 0) {
                                                    node.connect();
                                                }
                                            });
                                        });
                                    }
                                 }
                                for (var id in node.users) {
                                    if (node.users.hasOwnProperty(id)) {
                                        node.setConnectionState(node.users[id], node.userConnectionState(node.users[id]));
                                        //if (node.primaryScadaStatus == "ONLINE" && typeof node.users[id].trySendBirth === 'function') {
                                        //    node.users[id].trySendBirth();
                                        //}
                                    }
                                }
                            });

                            if (node.primaryScadaStatus === "ONLINE") {
                                node.emptyDDataBuffer()
                            }

                        } else {
                        // Send Node Birth right away if no primaryScada is configured
                            node.sendBirth();
                            node.emptyDDataBuffer();
                        }

                    });

                    node.client.on("reconnect", function() {
                        // [tck-id-topics-nbirth-bdseq-increment] Fires immediately before
                        // MQTT.js writes the new CONNECT, which is built from the options
                        // as they stand at that moment - so this is where the next
                        // session's bdSeq and will are put in place. The NBIRTH that
                        // follows the CONNACK then carries the same bdSeq.
                        node.registerNextWill();
                        for (var id in node.users) {
                            if (node.users.hasOwnProperty(id)) {
                                node.setConnectionState(node.users[id], "RECONNECTING");
                            }
                        }
                    });
                    //TODO: what to do with this event? Anything? Necessary?
                    node.client.on("disconnect", function(packet) {
                        //Emitted after receiving disconnect packet from broker. MQTT 5.0 feature.
                        //var rc = packet && packet.properties && packet.properties.reasonString;
                        //var rc = packet && packet.properties && packet.reasonCode;
                        //TODO: If keeping this event, do we use these? log these?
                    });
                    // Register disconnect handlers
                    node.client.on('close', function () {
                        // A client that was replaced says nothing about the current one
                        if (node.client !== client) {
                            return;
                        }
                        node.resetDeviceBirths();
                        // The session is gone; the next one must birth again.
                        node.nbirthSent = false;
                        if (node.connected) {
                            node.connected = false;


                            node.log(RED._("mqtt-sparkplug-plus.state.disconnected",{broker:(node.clientid?node.clientid+"@":"")+node.brokerurl}));
                            for (var id in node.users) {
                                if (node.users.hasOwnProperty(id)) {
                                    node.setConnectionState(node.users[id], "DISCONNECTED");
                                }
                            }
                        } else if (node.connecting) {
                            node.log(RED._("mqtt-sparkplug-plus.state.connect-failed",{broker:(node.clientid?node.clientid+"@":"")+node.brokerurl}));
                        }
                    });

                    // The client's own reconnect logic recovers from these, but swallowing
                    // them entirely hides *why* a connection never comes up - bad
                    // credentials, a rejected certificate, an unknown host. Identical
                    // consecutive errors are reported once so a permanent failure does not
                    // restate itself on every reconnect interval.
                    node.client.on('error', function (error) {
                        let message = error && error.message ? error.message : String(error);
                        if (message !== node.lastConnectionError) {
                            node.lastConnectionError = message;
                            node.error(RED._("mqtt-sparkplug-plus.errors.connection-error", {
                                broker: node.brokerurl,
                                error: message
                            }));
                        }
                    });
                }catch(err) {
                    console.log(err);
                }
            }
        };

        /**
         * Handle NCMD commands from Broker
         * @param {object} payload sparkplug encoded payload
         */
        this.handleNCMD = function(payload) {
            try {
                payload = maybeDecompressPayload(sparkplugDecode(payload));
                if (payload.hasOwnProperty("metrics") && Array.isArray(payload.metrics)){
                    payload.metrics.forEach(m => {
                        if (typeof m === 'object' && m.hasOwnProperty("name") && m.name) {
                            if (m.name.toLowerCase() === "node control/rebirth") {
                                
                                //let bMsg = this.getDeathPayload();
                                //if(bMsg) {
                                //    node.publish(bMsg, !this.shouldBuffer, f => {});  // send the message 
                                //}

                                // A Rebirth re-births an established session, so it
                                // must bypass the once-per-session guard.
                                node.sendBirth(true);
                            }else
                            {
                                node.warn(`NCMD command ${m.name} is not supported`);
                            }
                        }else {
                            node.warn(`invalid NCMD received`);
                        }
                    })
                }else {
                    node.warn(RED._("mqtt-sparkplug-plus.errors.unable-to-decode-message", {type : "NCMD", error: "Metrics is not an Array"}));
                }

            }catch (e) {
                node.error(RED._("mqtt-sparkplug-plus.errors.unable-to-decode-message", {type : "NCMD", error: e.toString()}));
            }
        };

        this.subscriptionIds = {};
        this.subid = 1;
        /**
         * Subscribe to a MQTT Topic
         * @param {string} topic the topic to subscribe to 
         * @param {object} options objects for the subsribtion
         * @param {function} callback a function that will be called when new data comes in 
         * @param {*} ref 
         */
        this.subscribe = function (topic,options,callback,ref) {
            ref = ref||0;
            var qos;
            if(typeof options == "object") {
                qos = options.qos;
            } else {
                qos = options;
                options = {};
            }
            options.qos = qos;
            if (!node.subscriptionIds[topic]) {
                node.subscriptionIds[topic] = node.subid++;
            }
            options.properties = options.properties || {};
            options.properties.subscriptionIdentifier = node.subscriptionIds[topic];

            node.subscriptions[topic] = node.subscriptions[topic]||{};
            var sub = {
                topic:topic,
                qos:qos,
                options:options,
                handler:function(mtopic,mpayload, mpacket) {
                    if(mpacket.properties && options.properties && mpacket.properties.subscriptionIdentifier && options.properties.subscriptionIdentifier && (mpacket.properties.subscriptionIdentifier !== options.properties.subscriptionIdentifier) ) {
                        //do nothing as subscriptionIdentifier does not match
                        // node.debug(`> no match - this nodes subID (${options.properties.subscriptionIdentifier}) !== packet subID (${mpacket.properties.subscriptionIdentifier})`); //TODO: remove
                    } else if (matchTopic(topic,mtopic)) {
                        // node.debug(`>  MATCHED '${topic}' to '${mtopic}' - performing callback`); //TODO: remove
                        callback(mtopic,mpayload, mpacket);
                    } else {
                        // node.debug(`> no match / no callback`); //TODO: remove
                    }
                },
                ref: ref
            };
            // Replacing a subscription must also replace its listener, or each message
            // is handled twice. On a reconnect the stored ones are already listening.
            let replaced = node.subscriptions[topic][ref];
            if (replaced && node.client) {
                node.client.removeListener('message', replaced.handler);
            }
            node.subscriptions[topic][ref] = sub;
            // When disconnecting, it is subscribed on the next connect
            if (node.connected && !node.client.disconnecting) {
                // node.debug(`this.subscribe - registering handler ref ${ref} for ${topic} and subscribing `+JSON.stringify(options)); //TODO: remove
                node.client.on('message',sub.handler);
                node.client.subscribe(topic, options);
            }
        };

        /**
         * Unsubscribe from topic
         * @param {string} topic 
         * @param {object} ref 
         * @param {*} removed not used ()
         */
        this.unsubscribe = function (topic, ref, removed) {
            ref = ref||0;
            var sub = node.subscriptions[topic];
            if (sub) {
                if (sub[ref]) {
                    if (node.client) {
                        node.client.removeListener('message',sub[ref].handler);
                    }
                    
                    delete sub[ref];
                }
                //TODO: Review. The `if(removed)` was commented out to always delete and remove subscriptions.
                // if we dont then property changes dont get applied and old subs still trigger
                //if (removed) {

                if (Object.keys(sub).length === 0) {
                    delete node.subscriptions[topic];
                    delete node.subscriptionIds[topic];
                    if (node.connected && !node.client.disconnecting) {
                        node.client.unsubscribe(topic);
                    }
                }
                //}
            } else {
                // _debug += "sub not found! "; //TODO: remove
            }
            // node.debug(_debug); //TODO: remove
            
        };

        /**
         * 
         * @param {object} msg 
         * @param {function} done 
         * @param {boolean} bypassQueue 
         */
        this.publish = function (msg, bypassQueue, done) {

            if (true)  { // (node.connected && (!node.enableStoreForward || (node.primaryScadaStatus === "ONLINE") || bypassQueue)) {
                if (msg.payload === null || msg.payload === undefined) {
                    msg.payload = "";
                } else if (!Buffer.isBuffer(msg.payload)) {
                    if (typeof msg.payload === "object") {
                        msg.payload = JSON.stringify(msg.payload);
                    } else if (typeof msg.payload !== "string") {
                        msg.payload = "" + msg.payload;
                    }
                }
                var options = {
                    qos: msg.qos || 0,
                    retain: msg.retain || false
                };
    
                node.client.publish(msg.topic, msg.payload, options, function(err) {
                    done && done(err);
                    return;
                });
            } else {
               console.log("This should not happen");
                done && done();
            }
        };

        this.on('close', function(done) {
            // Depending on how Node-RED orders shutdown this may run before any device
            // node deregisters - in the TCK's flow it always does, because that flow's
            // nodes are all config nodes and the broker is created (and so stopped)
            // first. Setting closing=true up front used to make every later deregister
            // early-return, so the NDEATH sequence never ran and the node disconnected
            // silently. Publish the deaths first, and only then mark ourselves closing.
            node.sendDeathsAndDisconnect(function() {
                node.closing = true;
                // done() comes from the end() callback rather than a 'close' listener:
                // if the client was already ended that event has passed and a listener
                // would never fire, hanging Node-RED's shutdown.
                done();
            });
        });
    }

    RED.nodes.registerType("mqtt-sparkplug-broker", MQTTBrokerNode,{
        credentials: {
            user: {type:"text"},
            password: {type: "password"}
        }
    });

    /**
     * MQTT In node subscribes to MQTT Topics and output them to Node-Red as messages
     * @param {object} n node 
     * @returns 
     */
    function MQTTInNode(n) {
        RED.nodes.createNode(this,n);
        this.topic = n.topic;
        this.qos = parseInt(n.qos);
        this.name = n.name;
        
        this.shouldBuffer = false; // hardcoded as in node will never write

        if (isNaN(this.qos) || this.qos < 0 || this.qos > 2) {
            this.qos = 2;
        }
        this.broker = n.broker;
        this.brokerConn = RED.nodes.getNode(this.broker);
        if (!/^(#$|(\+|[^+#]*)(\/(\+|[^+#]*))*(\/(\+|#|[^+#]*))?$)/.test(this.topic)) {
            return this.warn(RED._("mqtt-sparkplug-plus.errors.invalid-topic"));
        }

        var node = this;
        if (this.brokerConn) {
            if (this.topic) {
                node.brokerConn.register(this);
                let options = { qos: this.qos };

                this.brokerConn.subscribe(this.topic,options, function(topic,payload,packet) {
                    
                    // Decode Payload
                    try {
                        if (topic.startsWith("spBv1.0/")) {
                            payload = maybeDecompressPayload(sparkplugDecode(payload));
                        }
                        var msg = {topic:topic, payload:payload, qos:packet.qos, retain:packet.retain};
                        node.send(msg);
                    } catch (e) {
                    node.error(RED._("mqtt-sparkplug-plus.errors.unable-to-decode-message", {type : "Unknown", error: e.toString()}));
                    }
                    
                }, this.id);
            }
            else {
                this.error(RED._("mqtt-sparkplug-plus.errors.not-defined"));
            }
            this.on('close', function(removed, done) {
                if (node.brokerConn) {
                    node.brokerConn.unsubscribe(node.topic,node.id, removed);
                    node.brokerConn.deregister(node,done);
                }
            });
        } else {
            this.error(RED._("mqtt-sparkplug-plus.errors.missing-config"));
        }
    }
    RED.nodes.registerType("mqtt sparkplug in", MQTTInNode);

    function MQTTOutNode(n) {
        RED.nodes.createNode(this,n);
        this.topic = n.topic;
        this.qos = n.qos || null;
        this.retain = n.retain;
        this.broker = n.broker;
        this.shouldBuffer = false; // hardcoded - buffering NCMD/DCMD is a bad idea... if we enable, then it shnould come with a big warning.
        
        this.brokerConn = RED.nodes.getNode(this.broker);
        var node = this;

        if (this.brokerConn) {            
            this.on("input",function(msg,send,done) {

                // abort if not connected and node is not configured to buffer
                if (!node.brokerConn.connected && this.shouldBuffer !== true) {
                    return;
                }
                if (msg.qos) {
                    msg.qos = parseInt(msg.qos);
                    if ((msg.qos !== 0) && (msg.qos !== 1) && (msg.qos !== 2)) {
                        msg.qos = null;
                    }
                }
                msg.qos = Number(node.qos || msg.qos || 0);
                msg.retain = node.retain || msg.retain || false;
                msg.retain = ((msg.retain === true) || (msg.retain === "true")) || false;
                /** If node property exists, override/set that to property in msg  */
                let msgPropOverride = function(propName) { if(node[propName]) { msg[propName] = node[propName]; } }
                msgPropOverride("topic");

                if (msg.hasOwnProperty("payload")) {
                    let topicOK = msg.hasOwnProperty("topic") && (typeof msg.topic === "string") && (msg.topic !== "");
                    if (topicOK) { // topic must exist
                            // Sparkplug dates are always send a Unix Time
                        if (msg.payload.timestamp instanceof Date && !isNaN(msg.payload.timestamp)) {
                            msg.payload.timestamp = msg.payload.timestamp.getTime();
                        }
                        try{
                            if (this.brokerConn.compressAlgorithm) {
                                msg.payload =  compressPayload(msg.payload, { algorithm : this.brokerConn.compressAlgorithm});
                            }
                        }
                        catch (e) {
                            this.warn(RED._("mqtt-sparkplug-plus.errors.unable-to-encode-message", { error: e.toString()}));
                        }

                        try {
                            var isOnline = (node.brokerConn.enableStoreForward && node.brokerConn.primaryScadaStatus === "ONLINE" && node.brokerConn.connected) ||
                                            (!node.brokerConn.enableStoreForward && node.brokerConn.connected);
                            msg.payload =  sparkplugEncode(msg.payload); 

                            if (isOnline) {
                                this.brokerConn.publish(msg, !this.shouldBuffer, done);  // send the message
                            } else {
                                 // ddata queue will be flushed as soon as the conncetion is back online.
                                 this.brokerConn.addItemToQueue("ddata", msg);
                            }
                        } catch (e) {
                            done(e);
                        }
                    } else {
                        node.warn(RED._("mqtt-sparkplug-plus.errors.invalid-topic"));
                        done();
                    }
                } else {
                    done();
                }
            });
            node.brokerConn.register(node);
            this.on('close', function(done) {
                node.brokerConn.deregister(node,done);
            });
        } else {
            this.error(RED._("mqtt-sparkplug-plus.errors.missing-config"));
        }
    }
    RED.nodes.registerType("mqtt sparkplug out",MQTTOutNode);
};

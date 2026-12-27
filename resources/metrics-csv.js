/**
 * CSV import/export of a device's metric list (issue #51).
 *
 * Loaded by the editor through Node-RED's /resources route, and by the unit tests
 * through require(), so it must not touch the DOM or any Node-RED API.
 */
(function(root, factory) {
    if (typeof module === "object" && module.exports) {
        module.exports = factory();
    } else {
        root.SparkplugMetricsCsv = factory();
    }
})(typeof self !== "undefined" ? self : this, function() {
    "use strict";

    // Excel writes semicolons in locales where the comma is the decimal separator,
    // and tabs for its "Unicode Text" format.
    var DELIMITERS = [",", ";", "\t"];

    /**
     * Decode the bytes of a CSV file. Excel's plain "CSV" format is Windows-1252 rather
     * than UTF-8, and "Unicode Text" is UTF-16.
     * @param  {ArrayBuffer|Uint8Array} buffer
     * @return {String}
     */
    function decode(buffer) {
        var bytes = new Uint8Array(buffer);
        if (bytes[0] === 0xFF && bytes[1] === 0xFE) return new TextDecoder("utf-16le").decode(bytes);
        if (bytes[0] === 0xFE && bytes[1] === 0xFF) return new TextDecoder("utf-16be").decode(bytes);
        try {
            return new TextDecoder("utf-8", { fatal: true }).decode(bytes);
        } catch (e) {
            return new TextDecoder("windows-1252").decode(bytes);
        }
    }

    /**
     * Split CSV text into records. Blank lines are dropped. Unquoted fields are trimmed,
     * quoted fields are kept as written.
     * @return {{records: Array<{line: Number, fields: String[]}>, unterminated: Number}}
     *         unterminated is the line of a quote that is never closed, or 0
     */
    function split(text, delimiter) {
        var records = [];
        var fields = [];
        var field = "";
        var quoted = false;     // the current field was quoted
        var quoteLine = 0;      // line of the quote we are inside of, 0 when outside
        var line = 1;
        var recordLine = 1;

        function endField() {
            fields.push(quoted ? field : field.trim());
            field = "";
            quoted = false;
        }
        function endRecord() {
            var blank = fields.length === 0 && !quoted && field.trim() === "";
            endField();
            if (!blank) records.push({ line: recordLine, fields: fields });
            fields = [];
        }

        for (var i = 0; i < text.length; i++) {
            var c = text[i];
            var newline = c === "\n" || c === "\r";
            if (c === "\r" && text[i + 1] === "\n") i++;

            if (quoteLine) {
                if (c === '"' && text[i + 1] === '"') { field += '"'; i++; }
                else if (c === '"') quoteLine = 0;
                else field += newline ? "\n" : c;
                if (newline) line++;
            } else if (newline) {
                endRecord();
                line++;
                recordLine = line;
            } else if (c === delimiter) {
                endField();
            } else if (c === '"' && !quoted && field.trim() === "") {
                field = "";
                quoted = true;
                quoteLine = line;
            } else if (!quoted || c.trim() !== "") { // ignore padding after a closing quote
                field += c;
            }
        }
        endRecord();
        return { records: records, unterminated: quoteLine };
    }

    /** Column positions if the record is a header row, otherwise null. */
    function readHeader(record) {
        var titles = record.fields.map(function(f) { return f.toLowerCase().replace(/[\s_]/g, ""); });
        var name = titles.indexOf("name");
        var type = titles.indexOf("datatype");
        if (type === -1) type = titles.indexOf("type");
        return name !== -1 && type !== -1 ? { name: name, type: type } : null;
    }

    function parseWith(text, delimiter, resolveType) {
        var result = split(text, delimiter);
        var records = result.records;
        var metrics = [];
        var errors = [];
        var seen = new Map();

        var header = records.length ? readHeader(records[0]) : null;
        var columns = header || { name: 0, type: 1 };

        records.slice(header ? 1 : 0).forEach(function(record) {
            function fail(code, value) {
                errors.push({ line: record.line, code: code, value: value || "" });
            }
            var name = record.fields[columns.name] || "";
            var typeText = (record.fields[columns.type] || "").trim();
            // Rows Excel leaves behind for cleared cells: ",,"
            if (record.fields.every(function(f) { return f.trim() === ""; })) return;

            if (name.trim() === "") return fail("missing-name");
            // The editor's text input would silently drop the line break.
            if (name.indexOf("\n") !== -1) return fail("line-break", name.replace(/\n/g, " "));
            if (typeText === "") return fail("missing-type", name);
            var dataType = resolveType(typeText);
            if (!dataType) return fail("unknown-type", typeText);
            if (seen.has(name)) return fail("duplicate", name);

            seen.set(name, true);
            metrics.push({ name: name, dataType: dataType });
        });

        if (result.unterminated) {
            // Everything after the quote was swallowed, so other errors are just noise.
            errors = [{ line: result.unterminated, code: "unterminated-quote", value: "" }];
        }
        return { metrics: metrics, errors: errors };
    }

    /**
     * Parse a CSV file with a name and a data type per row. The delimiter is detected
     * and a header row is optional; with one, the columns can be in any order and
     * unknown columns are ignored.
     *
     * @param  {String}   text
     * @param  {String[]} dataTypes  Sparkplug data types, matched case-insensitively
     * @param  {String[]} templates  Template names, which must match exactly
     * @return {{metrics: Array<{name: String, dataType: String}>,
     *           errors: Array<{line: Number, code: String, value: String}>}}
     */
    function parse(text, dataTypes, templates) {
        text = text.replace(/^\uFEFF/, "");
        var exact = new Set(dataTypes.concat(templates || []));
        var byLowerCase = new Map(dataTypes.map(function(t) { return [t.toLowerCase(), t]; }));
        function resolveType(type) {
            return exact.has(type) ? type : byLowerCase.get(type.toLowerCase());
        }

        // The right delimiter is the one that makes sense of the most rows. If none
        // does, prefer the one that at least finds a second column, for better errors.
        function score(result) {
            var typed = result.errors.filter(function(e) { return e.code !== "missing-type"; });
            return [result.metrics.length, typed.length];
        }
        return DELIMITERS.map(function(d) {
            return parseWith(text, d, resolveType);
        }).reduce(function(best, result) {
            var a = score(best), b = score(result);
            return b[0] > a[0] || (b[0] === a[0] && b[1] > a[1]) ? result : best;
        });
    }

    function quote(value) {
        return /[",;\t\r\n]|^\s|\s$/.test(value) ? '"' + value.replace(/"/g, '""') + '"' : value;
    }

    /**
     * @param  {Array<{name: String, dataType: String}>} metrics
     * @return {String} CSV text with a header row
     */
    function stringify(metrics) {
        return [{ name: "name", dataType: "dataType" }].concat(metrics).map(function(m) {
            return quote(m.name) + "," + quote(m.dataType) + "\r\n";
        }).join("");
    }

    return { decode: decode, parse: parse, stringify: stringify };
});

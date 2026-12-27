// CSV import/export of device metrics (issue #51). No broker needed.
var should = require("should");
var csv = require("../resources/metrics-csv");

var TYPES = ["Int32", "Double", "Boolean", "String", "StringArray"];

function parse(text, templates) {
	return csv.parse(text, TYPES, templates || []);
}

function metrics(text, templates) {
	var result = parse(text, templates);
	result.errors.should.eql([]);
	return result.metrics.map(m => [m.name, m.dataType]);
}

function errors(text, templates) {
	return parse(text, templates).errors.map(e => [e.line, e.code, e.value]);
}

describe('Metrics CSV', function () {

	describe('parse', function () {
		var expected = [["Machine1/Speed", "Double"], ["Machine1/Running", "Boolean"]];

		it('reads rows with a header', function () {
			metrics("name,dataType\nMachine1/Speed,Double\nMachine1/Running,Boolean\n").should.eql(expected);
		});

		it('reads rows without a header', function () {
			metrics("Machine1/Speed,Double\nMachine1/Running,Boolean").should.eql(expected);
		});

		it('uses the header to locate the columns and ignores the others', function () {
			metrics("Data Type,unit,Name\nDouble,rpm,Machine1/Speed\nBoolean,,Machine1/Running").should.eql(expected);
		});

		it('prefers a dataType column over a type column, in any order', function () {
			metrics("name,type,dataType\nMachine1/Speed,metric,Double\nMachine1/Running,metric,Boolean").should.eql(expected);
			metrics("name,dataType,type\nMachine1/Speed,Double,metric\nMachine1/Running,Boolean,metric").should.eql(expected);
			metrics("name,unit,type\nMachine1/Speed,rpm,Double\nMachine1/Running,,Boolean").should.eql(expected);
		});

		[[";", "semicolon"], ["\t", "tab"]].forEach(function ([d, label]) {
			it(`detects a ${label} delimiter`, function () {
				metrics(`name${d}dataType\nMachine1/Speed${d}Double\nMachine1/Running${d}Boolean`).should.eql(expected);
				metrics(`Machine1/Speed${d}Double\nMachine1/Running${d}Boolean`).should.eql(expected);
			});
		});

		it('is not fooled by another delimiter inside the names', function () {
			metrics("a,b;Int32\nc,d;Double").should.eql([["a,b", "Int32"], ["c,d", "Double"]]);
		});

		it('handles a BOM, CRLF and CR line endings, blank lines and padding', function () {
			metrics("\uFEFFname,dataType\r\n\r\n Machine1/Speed , Double \r\n,\r\nMachine1/Running,Boolean\r\n\r\n").should.eql(expected);
			metrics("Machine1/Speed,Double\rMachine1/Running,Boolean\r").should.eql(expected);
		});

		it('handles quoted fields', function () {
			metrics('"a,b",Int32\n"say ""hi""", "Double" \n" padded ",String')
				.should.eql([["a,b", "Int32"], ['say "hi"', "Double"], [" padded ", "String"]]);
		});

		it('matches data types case-insensitively but templates exactly', function () {
			metrics("a,INT32\nb,stringarray\nc,MotorType", ["MotorType"])
				.should.eql([["a", "Int32"], ["b", "StringArray"], ["c", "MotorType"]]);
			errors("a,Int32\nc,motortype", ["MotorType"]).should.eql([[2, "unknown-type", "motortype"]]);
		});

		it('accepts metric names that are also object members', function () {
			metrics("constructor,Int32\ntoString,Int32").should.have.length(2);
			errors("a,constructor").should.eql([[1, "unknown-type", "constructor"]]);
		});

		it('returns nothing for an empty or header-only file', function () {
			metrics("").should.eql([]);
			metrics("name,dataType\n").should.eql([]);
		});

		it('reports every bad row with its line number', function () {
			errors("name,dataType\n\nok,Int32\n,Int32\nb\nc,Integer\nok,Double\n").should.eql([
				[4, "missing-name", ""],
				[5, "missing-type", "b"],
				[6, "unknown-type", "Integer"],
				[7, "duplicate", "ok"]
			]);
		});

		it('reports unknown types also when no row is valid', function () {
			errors("a;Integer\nb;Real").should.eql([[1, "unknown-type", "Integer"], [2, "unknown-type", "Real"]]);
		});

		it('reports line breaks in names, and keeps counting lines after them', function () {
			errors('"a\r\nb",Int32\nc,Nope\nd,Int32').should.eql([[1, "line-break", "a b"], [3, "unknown-type", "Nope"]]);
		});

		it('reports a quote that is never closed', function () {
			errors('a,Int32\n"b,Int32\nc,Int32\n').should.eql([[2, "unterminated-quote", ""]]);
		});
	});

	describe('decode', function () {
		var text = "Kølevand,Int32";

		it('reads UTF-8, UTF-16 and Windows-1252', function () {
			csv.decode(Buffer.from(text, "utf8")).should.equal(text);
			csv.decode(Buffer.from("\uFEFF" + text, "utf16le")).should.equal(text);
			csv.decode(Buffer.from("\uFEFF" + text, "utf16le").swap16()).should.equal(text);
			csv.decode(Buffer.from(text, "latin1")).should.equal(text);
		});
	});

	describe('stringify', function () {
		it('writes a header and quotes only what needs it', function () {
			csv.stringify([{ name: "a/b", dataType: "Int32" }, { name: 'c,"d"', dataType: "Double" }])
				.should.equal('name,dataType\r\na/b,Int32\r\n"c,""d""",Double\r\n');
		});

		it('round-trips through parse', function () {
			var list = ["a", " a ", "a,b", "a;b", "a\tb", '"', 'x"y', "å/æ", "name"].map(name => ({ name: name, dataType: "Int32" }));
			parse(csv.stringify(list)).should.eql({ metrics: list, errors: [] });
		});
	});
});

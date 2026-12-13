use std::collections::BTreeMap;
use std::io::Cursor;

use nexusflow_engine::csv_codec::{
    infer_schema_from_csv, parse_csv, parse_csv_default, write_csv, write_csv_default,
    CsvBatchReader, CsvOptions,
};
use nexusflow_engine::json_codec::{
    parse_json, parse_json_with_depth, parse_ndjson_records, parse_record, records_to_ndjson,
    to_json, to_json_pretty, NdjsonReader, NdjsonWriter,
};
use nexusflow_engine::types::{EngineError, FieldType, Record, Value};

#[test]
fn json_primitives_escapes_and_surrogates() {
    assert_eq!(parse_json("null").unwrap(), Value::Null);
    assert_eq!(parse_json("true").unwrap(), Value::Bool(true));
    assert_eq!(parse_json("false").unwrap(), Value::Bool(false));
    assert_eq!(parse_json("-42").unwrap(), Value::Int(-42));
    assert_eq!(parse_json("3.14159").unwrap(), Value::Float(3.14159));
    assert_eq!(parse_json("1e3").unwrap(), Value::Float(1000.0));
    assert_eq!(parse_json("-2.5E-2").unwrap(), Value::Float(-0.025));

    // Escapes + UTF-16 surrogate pair for U+1F680 (ROCKET)
    let s = parse_json(r#""hello\n\t\"world\"\/\b\f\u0041\uD83D\uDE80""#).unwrap();
    assert_eq!(
        s,
        Value::Str("hello\n\t\"world\"/\x08\x0cA🚀".to_string())
    );
}

#[test]
fn json_error_cases_and_depth_limit() {
    assert!(matches!(parse_json(""), Err(EngineError::ParseError { .. })));
    assert!(matches!(parse_json("007"), Err(EngineError::ParseError { .. })));
    assert!(matches!(parse_json("{\"a\":1,}"), Err(EngineError::ParseError { .. })));
    assert!(matches!(parse_json("[1 2]"), Err(EngineError::ParseError { .. })));
    assert!(matches!(
        parse_json(r#""\uD800""#),
        Err(EngineError::ParseError { .. })
    ));
    assert!(matches!(
        parse_json(r#""\uDC00""#),
        Err(EngineError::ParseError { .. })
    ));

    let deep = "[[[[1]]]]";
    assert!(parse_json_with_depth(deep, 4).is_ok());
    assert!(parse_json_with_depth(deep, 3).is_err());
}

#[test]
fn json_record_and_ndjson_roundtrip() {
    let rec1 = Record::new()
        .with_field("id", 1)
        .with_field("service", "auth")
        .with_field("ok", true);
    let rec2 = Record::new()
        .with_field("id", 2)
        .with_field("service", "ingest")
        .with_field("latency", 12.5);

    let ndjson = records_to_ndjson(&[rec1.clone(), rec2.clone()]);
    let parsed = parse_ndjson_records(&ndjson).unwrap();
    assert_eq!(parsed.len(), 2);
    assert_eq!(parsed[0].fields, rec1.fields);
    assert_eq!(parsed[1].fields, rec2.fields);

    let pretty = to_json_pretty(&rec1.to_value());
    let reparsed = parse_record(&pretty).unwrap();
    assert_eq!(reparsed.fields, rec1.fields);
    assert_eq!(to_json(&reparsed.to_value()), to_json(&rec1.to_value()));
}

#[test]
fn ndjson_streaming_reader_and_writer() {
    let mut buf = Vec::new();
    {
        let mut writer = NdjsonWriter::new(&mut buf);
        for i in 0..5 {
            let rec = Record::new().with_field("seq", i).with_field("tag", "stream");
            writer.write_record(&rec).unwrap();
        }
        writer.flush().unwrap();
    }

    let reader = NdjsonReader::new(Cursor::new(buf));
    let values: Vec<Value> = reader.collect::<Result<Vec<_>, _>>().unwrap();
    assert_eq!(values.len(), 5);
    assert_eq!(values[4].get_path("seq"), Some(&Value::Int(4)));
}

#[test]
fn csv_custom_delimiter_no_header_and_schema_inference() {
    let tsv = "10\ttrue\t3.5\talpha\n20\tfalse\tNA\tbeta\n";
    let opts = CsvOptions {
        delimiter: '\t',
        has_header: false,
        ..CsvOptions::default()
    };
    let (headers, records) = parse_csv(tsv, &opts).unwrap();
    assert_eq!(headers, vec!["col_0", "col_1", "col_2", "col_3"]);
    assert_eq!(records.len(), 2);
    assert_eq!(records[0].get("col_0"), Some(&Value::Int(10)));
    assert_eq!(records[0].get("col_1"), Some(&Value::Bool(true)));
    assert_eq!(records[0].get("col_2"), Some(&Value::Float(3.5)));
    assert_eq!(records[1].get("col_2"), Some(&Value::Null));

    let schema = infer_schema_from_csv("tsv_table", &headers, &records);
    assert_eq!(schema.field("col_0").unwrap().field_type, FieldType::Int);
    assert_eq!(schema.field("col_1").unwrap().field_type, FieldType::Bool);
    assert_eq!(schema.field("col_2").unwrap().field_type, FieldType::Float);
    assert!(schema.field("col_2").unwrap().nullable);
    assert_eq!(schema.field("col_3").unwrap().field_type, FieldType::Str);

    let out = write_csv(&headers, &records, &opts);
    let (_, reparsed) = parse_csv(&out, &opts).unwrap();
    assert_eq!(reparsed.len(), 2);
}

#[test]
fn csv_edge_cases_and_batch_streaming() {
    let csv = "id,notes\n1,\"quoted \"\"inner\"\" text\"\n2,\"multi\nline\ncell\"\n3,plain\n";
    let (headers, records) = parse_csv_default(csv).unwrap();
    assert_eq!(headers, vec!["id", "notes"]);
    assert_eq!(records.len(), 3);
    assert_eq!(
        records[0].get("notes"),
        Some(&Value::Str("quoted \"inner\" text".into()))
    );
    assert_eq!(
        records[1].get("notes"),
        Some(&Value::Str("multi\nline\ncell".into()))
    );

    let re_csv = write_csv_default(&records);
    let mut batch_reader = CsvBatchReader::new(Cursor::new(re_csv.as_bytes()), CsvOptions::default());
    let b1 = batch_reader.next_batch(2).unwrap().unwrap();
    assert_eq!(b1.len(), 2);
    let b2 = batch_reader.next_batch(2).unwrap().unwrap();
    assert_eq!(b2.len(), 1);
    assert!(batch_reader.next_batch(2).unwrap().is_none());

    // Unterminated quote should return ParseError
    let bad_csv = "a,b\n1,\"unclosed";
    assert!(matches!(
        parse_csv_default(bad_csv),
        Err(EngineError::ParseError { .. })
    ));

    let mut nested = BTreeMap::new();
    nested.insert("x".into(), Value::Int(1));
    assert_eq!(Value::Object(nested).get_path("x"), Some(&Value::Int(1)));
}

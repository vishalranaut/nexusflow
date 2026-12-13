use nexusflow_engine::query::{
    parse_filter_expr, AggFunc, AggSpec, JoinSpec, JoinType, Predicate, QueryExecutor, QueryPlan,
    SortKey,
};
use nexusflow_engine::types::{EngineError, Record, Value};

fn dataset() -> Vec<Record> {
    vec![
        Record::new()
            .with_field("id", 1)
            .with_field("region", "us-east")
            .with_field("tier", "pro")
            .with_field("spend", 120.0)
            .with_field("email", "alice@acme.io"),
        Record::new()
            .with_field("id", 2)
            .with_field("region", "us-east")
            .with_field("tier", "free")
            .with_field("spend", 15.0)
            .with_field("email", "bob@gmail.com"),
        Record::new()
            .with_field("id", 3)
            .with_field("region", "eu-west")
            .with_field("tier", "pro")
            .with_field("spend", 240.0)
            .with_field("email", "carol@acme.io"),
        Record::new()
            .with_field("id", 4)
            .with_field("region", "eu-west")
            .with_field("tier", "enterprise")
            .with_field("spend", 980.0)
            .with_field("email", "dave@corp.org"),
        Record::new()
            .with_field("id", 5)
            .with_field("region", "ap-south")
            .with_field("tier", "pro")
            .with_field("spend", Value::Null)
            .with_field("email", "erin@acme.io"),
    ]
}

#[test]
fn predicates_and_regex_matching() {
    let data = dataset();

    let plan = QueryPlan::new()
        .filter(Predicate::And(vec![
            Predicate::In(
                "tier".into(),
                vec![Value::Str("pro".into()), Value::Str("enterprise".into())],
            ),
            Predicate::IsNotNull("spend".into()),
            Predicate::Or(vec![
                Predicate::RegexLike("email".into(), r"@acme\.io$".into()),
                Predicate::Gte("spend".into(), Value::Float(500.0)),
            ]),
        ]))
        .sort(vec![SortKey::desc("spend")])
        .project(vec!["id".into(), "email".into(), "spend".into()]);

    let res = QueryExecutor::execute(&plan, &data).unwrap();
    assert_eq!(res.rows_scanned, 5);
    assert_eq!(res.rows_returned, 3);
    assert_eq!(res.records[0].get("id"), Some(&Value::Int(4)));
    assert_eq!(res.records[1].get("id"), Some(&Value::Int(3)));
    assert_eq!(res.records[2].get("id"), Some(&Value::Int(1)));
    assert_eq!(res.records[0].get("region"), None);
}

#[test]
fn distinct_offset_limit_and_exclude() {
    let data = dataset();
    let plan = QueryPlan::new()
        .distinct(Some(vec!["region".into()]))
        .sort(vec![SortKey::asc("region")])
        .exclude(vec!["email".into()])
        .offset(1)
        .limit(1);

    let res = QueryExecutor::execute(&plan, &data).unwrap();
    assert_eq!(res.rows_returned, 1);
    assert_eq!(res.records[0].get("region"), Some(&Value::Str("eu-west".into())));
    assert_eq!(res.records[0].get("email"), None);
}

#[test]
fn group_by_all_aggregations() {
    let data = dataset();
    let plan = QueryPlan::new()
        .filter(Predicate::IsNotNull("spend".into()))
        .group_by(
            vec!["region".into()],
            vec![
                AggSpec::new("cnt", AggFunc::Count),
                AggSpec::new("non_null", AggFunc::CountNonNull("spend".into())),
                AggSpec::new("sum_spend", AggFunc::Sum("spend".into())),
                AggSpec::new("avg_spend", AggFunc::Avg("spend".into())),
                AggSpec::new("min_spend", AggFunc::Min("spend".into())),
                AggSpec::new("max_spend", AggFunc::Max("spend".into())),
                AggSpec::new("med_spend", AggFunc::Median("spend".into())),
                AggSpec::new("p95_spend", AggFunc::P95("spend".into())),
            ],
        )
        .sort(vec![SortKey::asc("region")]);

    let res = QueryExecutor::execute(&plan, &data).unwrap();
    assert_eq!(res.rows_returned, 2);

    let eu = &res.records[0];
    assert_eq!(eu.get("region"), Some(&Value::Str("eu-west".into())));
    assert_eq!(eu.get("cnt"), Some(&Value::Int(2)));
    assert_eq!(eu.get("sum_spend"), Some(&Value::Float(1220.0)));
    assert_eq!(eu.get("avg_spend"), Some(&Value::Float(610.0)));
    assert_eq!(eu.get("min_spend"), Some(&Value::Float(240.0)));
    assert_eq!(eu.get("max_spend"), Some(&Value::Float(980.0)));
    assert_eq!(eu.get("med_spend"), Some(&Value::Float(610.0)));
}

#[test]
fn hash_join_inner_left_right() {
    let left = vec![
        Record::new().with_field("user_id", 1).with_field("name", "Alice"),
        Record::new().with_field("user_id", 2).with_field("name", "Bob"),
    ];
    let right = vec![
        Record::new().with_field("user_id", 2).with_field("role", "admin"),
        Record::new().with_field("user_id", 3).with_field("role", "guest"),
    ];

    let inner = QueryExecutor::execute(
        &QueryPlan::new().hash_join(
            right.clone(),
            JoinSpec {
                join_type: JoinType::Inner,
                left_key: "user_id".into(),
                right_key: "user_id".into(),
                right_prefix: None,
            },
        ),
        &left,
    )
    .unwrap();
    assert_eq!(inner.rows_returned, 1);
    assert_eq!(inner.records[0].get("name"), Some(&Value::Str("Bob".into())));
    assert_eq!(inner.records[0].get("role"), Some(&Value::Str("admin".into())));

    let left_join = QueryExecutor::execute(
        &QueryPlan::new().hash_join(
            right.clone(),
            JoinSpec {
                join_type: JoinType::Left,
                left_key: "user_id".into(),
                right_key: "user_id".into(),
                right_prefix: Some("r_".into()),
            },
        ),
        &left,
    )
    .unwrap();
    assert_eq!(left_join.rows_returned, 2);

    let right_join = QueryExecutor::execute(
        &QueryPlan::new().hash_join(
            right,
            JoinSpec {
                join_type: JoinType::Right,
                left_key: "user_id".into(),
                right_key: "user_id".into(),
                right_prefix: None,
            },
        ),
        &left,
    )
    .unwrap();
    assert_eq!(right_join.rows_returned, 2);
}

#[test]
fn filter_expression_parser_and_error_handling() {
    let pred = parse_filter_expr("region == 'us-east' AND spend > 50 OR tier == 'enterprise'")
        .unwrap();
    let res = QueryExecutor::execute(&QueryPlan::new().filter(pred), &dataset()).unwrap();
    assert_eq!(res.rows_returned, 2);

    assert!(matches!(
        parse_filter_expr(""),
        Err(EngineError::QueryError(_))
    ));
    assert!(matches!(
        Predicate::RegexLike("email".into(), "[unclosed".into()).evaluate(&dataset()[0]),
        Err(EngineError::QueryError(_))
    ));
}

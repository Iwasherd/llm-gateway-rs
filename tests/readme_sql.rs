//! The SQL example in the README ("to add an operation") must run as
//! written, and the operation it adds must be served.

mod support;

use llm_gateway::interface::grpc::pb;
use support::{Harness, meta};

/// The fenced `sql` block of the README that adds the `extract` operation.
fn readme_example() -> String {
    let readme = include_str!("../README.md");
    readme
        .split("```sql\n")
        .skip(1)
        .filter_map(|rest| rest.split("```").next())
        .find(|block| block.contains("'extract'"))
        .expect("the README has the add-an-operation SQL example")
        .to_owned()
}

#[tokio::test]
async fn the_readme_sql_example_adds_a_working_operation() {
    let Some(h) = Harness::start().await else {
        return;
    };
    h.sql(&readme_example()).await;
    h.gateway.refresh_config().await.unwrap();

    let response = h
        .app()
        .await
        .run_text(meta("extract", 20_000), "Hello there")
        .await
        .unwrap();
    assert_eq!(response.status, pb::Status::Completed as i32);
    assert_eq!(response.route, pb::Route::Secondary as i32);
    assert_eq!(response.model, "demo-medium");
}

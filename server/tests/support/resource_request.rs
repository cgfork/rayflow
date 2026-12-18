use axum::{
    Router,
    http::{Method, StatusCode, header},
};
use serde_json::{Map, Value, json};

use crate::connect;

// Adapt the scenario fixtures to the RPC procedure and its flat request DTO.
pub async fn request(
    app: &Router,
    method: Method,
    resource: &str,
    payload: Value,
    expected: StatusCode,
) -> Value {
    let (path, query) = resource.split_once('?').unwrap_or((resource, ""));
    let segments: Vec<_> = path.trim_start_matches('/').split('/').collect();
    let mut params = match payload {
        Value::Null => Map::new(),
        Value::Object(object) => object,
        _ => panic!("request DTO must be an object"),
    };
    for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
        let value = match key.as_ref() {
            "before" | "limit" | "from_version" | "version" | "revision" => {
                json!(value.parse::<u64>().unwrap())
            }
            "online" => json!(value.parse::<bool>().unwrap()),
            _ => json!(value),
        };
        params.insert(key.into_owned(), value);
    }
    let mut add = |key: &str, segment: &str| {
        let value = percent_encoding::percent_decode_str(segment)
            .decode_utf8()
            .unwrap();
        params.insert(key.into(), json!(value));
    };

    let procedure = match (&method, segments.as_slice()) {
        (&Method::GET, ["assets"]) => "AssetService/ListAssets",
        (&Method::POST, ["assets", "prepare"]) => "AssetService/PrepareAsset",
        (&Method::POST, ["assets", id, "commit"]) => {
            add("asset_id", id);
            "AssetService/CommitAsset"
        }
        (&Method::POST, ["assets", id, "download"]) => {
            add("asset_id", id);
            "AssetService/DownloadAsset"
        }
        (&Method::POST, ["assets", name, "versions", version, action]) => {
            add("name", name);
            params.insert("version".into(), json!(version.parse::<u64>().unwrap()));
            match *action {
                "cancel" => "AssetService/CancelAsset",
                "import" => "AssetService/ImportAsset",
                _ => panic!("unknown asset action {action}"),
            }
        }
        (&Method::POST, ["job", "asset", "presign"]) => "AssetService/PresignJobAsset",
        (&Method::GET, ["graphs"]) => "GraphService/ListGraphs",
        (&Method::GET, ["graph_drafts"]) => "GraphService/ListDrafts",
        (&Method::GET, ["graphs", id]) => {
            add("graph_id", id);
            "GraphService/ReadGraph"
        }
        (&Method::GET, ["graphs", id, "draft"]) => {
            add("graph_id", id);
            "GraphService/ReadGraphDraft"
        }
        (&Method::PUT, ["graphs", id, "draft"]) => {
            add("graph_id", id);
            "GraphService/WriteGraphDraft"
        }
        (&Method::POST, ["graphs", id, "publish"]) => {
            add("graph_id", id);
            "GraphService/PublishGraphDraft"
        }
        (&Method::GET, ["graphs", id, "shared-nodes"]) => {
            add("graph_id", id);
            "GraphService/SharedGraphNodes"
        }
        (&Method::GET, ["graphs", id, "diff"]) => {
            add("graph_id", id);
            "GraphService/CompareGraphs"
        }
        (&Method::GET, ["runs", run_id]) => {
            add("run_id", run_id);
            "RunService/InspectRun"
        }
        (
            &Method::GET,
            [
                "runs",
                run_id,
                "node-runs",
                node_run_id,
                "artifacts",
                filename,
            ],
        ) => {
            add("run_id", run_id);
            add("node_run_id", node_run_id);
            add("filename", filename);
            "RunService/PresignJobArtifact"
        }
        (&Method::POST, ["runs", run_id, "files", "download"]) => {
            add("run_id", run_id);
            "RunService/DownloadRunFile"
        }
        (&Method::POST, ["runs", "start"]) => "RunService/StartRun",
        (&Method::POST, ["runs", "resume"]) => "RunService/ResumeRun",
        (&Method::POST, ["runs", "upgrade"]) => "RunService/UpgradeRun",
        (&Method::GET, ["jobs"]) => "JobService/ListJobs",
        (&Method::POST, ["jobs", "poll"]) => "JobService/PollJobs",
        (&Method::POST, ["job", "yield"]) => "JobService/YieldJob",
        (&Method::POST, ["job", "succeed"]) => "JobService/SucceedJob",
        (&Method::POST, ["job", "fail"]) => "JobService/FailJob",
        (&Method::POST, ["job", "input", "presign"]) => "JobService/PresignInput",
        (&Method::POST, ["job", "result", "prepare"]) => "JobService/PrepareJobArtifact",
        (&Method::POST, ["job", "result", "commit"]) => "JobService/CommitJobArtifact",
        (&Method::POST, ["job", "output", "prepare"]) => "JobService/PrepareOutput",
        (&Method::POST, ["job", "output", "commit"]) => "JobService/CommitOutput",
        _ => panic!("missing RPC mapping for {method} {resource}"),
    };
    let request = connect::request(procedure)
        .body(connect::body(procedure, Value::Object(params)))
        .unwrap();
    let (headers, payload) = connect::call(app, request, expected).await;
    if procedure == "RunService/PresignJobArtifact" {
        assert_eq!(headers[header::CACHE_CONTROL], "no-store");
    }
    payload
}

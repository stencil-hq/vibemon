//! The CI controller end to end: signed webhooks into the driver API, the
//! leader's controller against an in-process fake GitHub, and the lifecycle
//! harness's fake node (sandbox creates, the runner process, kills).

use std::{collections::BTreeMap, sync::Arc};

use axum::{
	Json, Router,
	extract::{Path, State},
	http::StatusCode,
	routing::{delete, get, post},
};
use parking_lot::Mutex;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use vmon_node::{
	api::{ArtifactInfo, GuestOs},
	ci_cache::{
		index::{self, Reserved},
		records::CacheScope,
	},
};

use super::webhook::sign;
use crate::{
	builds::art_key,
	lifecycle::tests::{Harness, artifact, eventually, harness_with},
	state::TeamLimits,
	store::{
		self,
		ci::{CiAppRow, InstallationSeen, JobState, RunnerState},
		templates::{RegisterBuild, RegisterOutcome},
	},
};

const WEBHOOK_SECRET: &str = "hook-secret";
const ADMIN: &str = "admin-token";
const TEMPLATE_LABEL: &str = "vmon-small/from=my-tpl";

/// Calls the fake GitHub received.
#[derive(Default)]
struct FakeGithub {
	/// `(repo, body)` of each JIT config request.
	jit:     Vec<(String, Value)>,
	/// Deleted runner ids.
	deleted: Vec<u64>,
	/// Login of every run's actor.
	actor:   String,
}

type Shared = Arc<Mutex<FakeGithub>>;

async fn token() -> Json<Value> {
	let expires = store::now() + chrono::Duration::hours(1);
	Json(json!({ "token": "ghs_test", "expires_at": expires }))
}

async fn jitconfig(
	State(github): State<Shared>,
	Path((owner, repo)): Path<(String, String)>,
	Json(body): Json<Value>,
) -> (StatusCode, Json<Value>) {
	let mut github = github.lock();
	github.jit.push((format!("{owner}/{repo}"), body.clone()));
	let id = 1000 + github.jit.len();
	let name = body["name"].as_str().unwrap_or_default().to_owned();
	(
		StatusCode::CREATED,
		Json(json!({
			"runner": { "id": id, "name": name, "status": "offline", "busy": false },
			"encoded_jit_config": format!("JIT-{name}"),
		})),
	)
}

async fn delete_runner(
	State(github): State<Shared>,
	Path((_, _, id)): Path<(String, String, u64)>,
) -> StatusCode {
	github.lock().deleted.push(id);
	StatusCode::NO_CONTENT
}

async fn run(State(github): State<Shared>) -> Json<Value> {
	let actor = github.lock().actor.clone();
	Json(json!({
		"actor": { "login": actor },
		"triggering_actor": { "login": actor },
		"event": "push",
		"head_branch": "main",
		"head_sha": "abc123",
		"pull_requests": [],
	}))
}

async fn fake_github() -> (String, Shared) {
	let github: Shared = Arc::default();
	let router = Router::new()
		.route("/app/installations/{id}/access_tokens", post(token))
		.route("/app/hook/deliveries", get(|| async { Json(json!([])) }))
		.route("/repos/{owner}/{repo}/actions/runners/generate-jitconfig", post(jitconfig))
		.route(
			"/repos/{owner}/{repo}/actions/runners",
			get(|| async { Json(json!({ "total_count": 0, "runners": [] })) }),
		)
		.route("/repos/{owner}/{repo}/actions/runners/{id}", delete(delete_runner))
		.route("/repos/{owner}/{repo}/actions/runs/{id}", get(run))
		.with_state(Arc::clone(&github));
	let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let url = format!("http://{}", listener.local_addr().unwrap());
	tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
	(url, github)
}

fn payload(
	action: &str,
	job_id: u64,
	labels: &[&str],
	runner: Option<&str>,
	private: bool,
) -> Value {
	let conclusion = match action {
		"completed" => Some("success"),
		_ => None,
	};
	json!({
		"action": action,
		"workflow_job": {
			"id": job_id,
			"run_id": 50,
			"run_attempt": 1,
			"workflow_name": "CI",
			"name": format!("test {job_id}"),
			"head_branch": "main",
			"head_sha": "abc123",
			"html_url": format!("https://github.com/acme/app/actions/runs/50/job/{job_id}"),
			"labels": labels,
			"status": action,
			"conclusion": conclusion,
			"runner_name": runner,
		},
		"repository": {
			"id": 77,
			"full_name": "acme/app",
			"private": private,
			"default_branch": "main",
		},
		"installation": { "id": 1 },
	})
}

async fn deliver(h: &Harness, event: &str, body: &Value) -> (StatusCode, Value) {
	deliver_as(h, event, body, "d-1").await
}

async fn deliver_as(h: &Harness, event: &str, body: &Value, guid: &str) -> (StatusCode, Value) {
	let signature = sign(WEBHOOK_SECRET.as_bytes(), body.to_string().as_bytes());
	let headers = [
		("x-github-event", event),
		("x-github-delivery", guid),
		("x-hub-signature-256", signature.as_str()),
	];
	let (status, reply, _) = h
		.api
		.call_with_headers("POST", "/ci/github/webhook", &headers, Some(body.clone()))
		.await;
	(status, reply)
}

async fn job_state(h: &Harness, job_id: u64) -> JobState {
	h.store.ci_job(job_id).await.unwrap().unwrap().state
}

async fn configure(h: &Harness) {
	let keys = &h.state.keys;
	let now = store::now();
	h.store
		.put_ci_app(&CiAppRow {
			app_id:             42,
			slug:               "vmon-ci".into(),
			name:               "vmon CI".into(),
			owner:              "acme".into(),
			html_url:           "https://github.com/apps/vmon-ci".into(),
			webhook_url:        None,
			dashboard_url:      None,
			client_id:          None,
			client_secret_enc:  None,
			private_key_enc:    keys.encrypt(include_bytes!("testdata/app-key.pem")),
			webhook_secret_enc: keys.encrypt(WEBHOOK_SECRET.as_bytes()),
			permissions:        None,
			created_at:         now,
			updated_at:         now,
		})
		.await
		.unwrap();
	h.store
		.upsert_ci_account(&InstallationSeen {
			installation_id: 1,
			login:           "acme".into(),
			kind:            "Organization".into(),
			suspended:       false,
			permissions:     Some(BTreeMap::from([("administration".to_owned(), "write".to_owned())])),
		})
		.await
		.unwrap();
	let team = h.team.id.clone();
	h.store
		.update_ci_account(1, |account| account.team_id = Some(team.clone()))
		.await
		.unwrap();
}

/// Requests of the fake deliveries API: the query of each list call and the
/// id of each payload fetch.
#[derive(Default)]
struct FakeDeliveries {
	base:    String,
	lists:   Vec<String>,
	fetched: Vec<u64>,
}

type SharedDeliveries = Arc<Mutex<FakeDeliveries>>;

async fn list_deliveries(
	State(fake): State<SharedDeliveries>,
	axum::extract::RawQuery(query): axum::extract::RawQuery,
) -> axum::response::Response {
	use axum::response::IntoResponse;
	let query = query.unwrap_or_default();
	let base = {
		let mut fake = fake.lock();
		fake.lists.push(query.clone());
		fake.base.clone()
	};
	let ago = |age: chrono::Duration| store::now() - age;
	let hours = chrono::Duration::hours;
	// 204: a relay answered GitHub without reaching vmon; 502: it failed.
	let delivery = |id: u64, guid: &str, event: &str, action: &str, age, status: u16| {
		json!({"id": id, "guid": guid, "delivered_at": ago(age), "redelivery": false,
			"status_code": status, "event": event, "action": action})
	};
	let (page, next) = if query.contains("cursor=v1_2") {
		// Page 2 reaches past the 24 h window: no page 3 is read.
		(
			vec![
				delivery(704, "guid-d", "workflow_job", "queued", hours(23), 502),
				delivery(703, "guid-c", "workflow_job", "queued", hours(30), 502),
			],
			Some("v1_3"),
		)
	} else if query.contains("cursor=v1_3") {
		(vec![delivery(705, "guid-e", "workflow_job", "queued", hours(31), 502)], None)
	} else {
		(
			vec![
				delivery(
					711,
					"guid-young",
					"workflow_job",
					"queued",
					chrono::Duration::seconds(5),
					204,
				),
				delivery(710, "guid-a", "workflow_job", "queued", hours(1), 204),
				delivery(709, "guid-push", "push", "", hours(1), 204),
				delivery(708, "guid-waiting", "workflow_job", "waiting", hours(1), 204),
				delivery(702, "guid-b", "workflow_job", "queued", hours(2), 204),
				delivery(701, "guid-b", "workflow_job", "queued", hours(3), 502),
			],
			Some("v1_2"),
		)
	};
	let mut response = Json(page).into_response();
	if let Some(cursor) = next {
		let link = format!("<{base}/app/hook/deliveries?per_page=100&cursor={cursor}>; rel=\"next\"");
		response.headers_mut().insert("link", link.parse().unwrap());
	}
	response
}

/// `GET /app/hook/deliveries/{id}`: guid-b carries a vmon job, guid-d a
/// payload vmon cannot handle.
async fn delivery_detail(State(fake): State<SharedDeliveries>, Path(id): Path<u64>) -> Json<Value> {
	fake.lock().fetched.push(id);
	let payload = match id {
		702 => payload("queued", 9, &[TEMPLATE_LABEL], None, false),
		_ => json!({ "action": "queued" }),
	};
	Json(json!({ "id": id, "request": { "headers": {}, "payload": payload } }))
}

/// Recovery on a busy shared app: a delivery a relay answered without
/// forwarding is fetched and its job recorded; the log is followed by cursor
/// until the window ends; handled, too young, foreign-event, untracked-action,
/// and old deliveries are skipped; an unhandleable one is fetched at most
/// three times; a complete pass is not read again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unhandled_deliveries_are_recovered_from_the_log() {
	let fake: SharedDeliveries = Arc::default();
	let router = Router::new()
		.route("/app/hook/deliveries", get(list_deliveries))
		.route("/app/hook/deliveries/{id}", get(delivery_detail))
		.with_state(Arc::clone(&fake));
	let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let url = format!("http://{}", listener.local_addr().unwrap());
	fake.lock().base.clone_from(&url);
	tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
	let h = harness_with(|config| config.ci_github_api = url).await;
	configure(&h).await;
	// vmon handled guid-a itself (the relay failed afterwards).
	let (status, _) = deliver_as(&h, "ping", &json!({"zen": "hi"}), "guid-a").await;
	assert_eq!(status, StatusCode::OK);
	assert!(h.store.ci_delivery_accepted("guid-a").await.unwrap());

	let github = super::github::Github::load(&h.state)
		.await
		.unwrap()
		.unwrap();
	super::controller::recover_deliveries(&h.state, &github)
		.await
		.unwrap();
	{
		let fake = fake.lock();
		assert_eq!(fake.lists.len(), 2, "{:?}", fake.lists);
		assert!(fake.lists[1].contains("cursor=v1_2"));
		let mut fetched = fake.fetched.clone();
		fetched.sort_unstable();
		// guid-b's newest attempt and guid-d; not guid-young, guid-a
		// (handled), the push, guid-waiting, guid-c (too old), or page 3.
		assert_eq!(fetched, [702, 704]);
	}
	let job = h
		.store
		.ci_job(9)
		.await
		.unwrap()
		.expect("guid-b's job is recorded");
	assert_eq!(job.repo, "acme/app");
	assert!(h.store.ci_delivery_accepted("guid-b").await.unwrap());

	// guid-d fails to apply: each pass rescans the whole window and fetches
	// it again until the cap; guid-b, now handled, is never fetched again.
	for _ in 0..3 {
		super::controller::recover_deliveries(&h.state, &github)
			.await
			.unwrap();
	}
	{
		let fake = fake.lock();
		assert_eq!(fake.fetched.iter().filter(|&&id| id == 704).count(), 3, "capped at three");
		assert_eq!(fake.fetched.iter().filter(|&&id| id == 702).count(), 1);
		assert_eq!(fake.lists.len(), 8, "{:?}", fake.lists);
	}
	// The last pass settled everything: the next reads only the newest page.
	super::controller::recover_deliveries(&h.state, &github)
		.await
		.unwrap();
	assert_eq!(fake.lock().lists.len(), 9);
	h.finish().await;
}

/// Overview problems name missing permissions of the app and installations.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn missing_permissions_are_setup_problems() {
	let h = harness_with(|_| {}).await;
	configure(&h).await;
	let mut app = h.store.ci_app().await.unwrap().unwrap();
	app.permissions = Some(BTreeMap::from([("actions".to_owned(), "read".to_owned())]));
	h.store.put_ci_app(&app).await.unwrap();
	h.store
		.upsert_ci_account(&InstallationSeen {
			installation_id: 1,
			login:           "acme".into(),
			kind:            "Organization".into(),
			suspended:       false,
			permissions:     Some(BTreeMap::from([
				("actions".to_owned(), "read".to_owned()),
				("administration".to_owned(), "read".to_owned()),
			])),
		})
		.await
		.unwrap();
	let headers = [("x-admin-token", ADMIN)];
	let (status, overview, _) = h
		.api
		.call_with_headers("GET", "/admin/ci", &headers, None)
		.await;
	assert_eq!(status, StatusCode::OK);
	let problems = overview["problems"].to_string();
	assert!(
		problems
			.contains("installation acme lacks Administration: write; runners cannot be registered"),
		"{problems}"
	);
	assert!(problems.contains("does not request Administration: write"), "{problems}");
	assert!(problems.contains("does not request Contents: read"), "{problems}");
	assert!(problems.contains("installation acme lacks Contents: read"), "{problems}");
	h.finish().await;
}

#[test]
fn rotation_visits_every_item() {
	let cursor = Mutex::new(None);
	let items = [1, 2, 3, 4, 5];
	assert_eq!(super::controller::rotate(&items, &cursor, 2), [1, 2]);
	assert_eq!(super::controller::rotate(&items, &cursor, 2), [3, 4]);
	assert_eq!(super::controller::rotate(&items, &cursor, 2), [5, 1]);
	// The cursor item may be gone by the next pass.
	assert_eq!(super::controller::rotate(&[2, 4, 6], &cursor, 2), [2, 4]);
	assert_eq!(super::controller::rotate(&[2, 4, 6], &cursor, 9), [6, 2, 4]);
	assert_eq!(super::controller::rotate::<i32>(&[], &cursor, 2), Vec::<i32>::new());
}

/// A job vmon refused that starts on a runner provisioned for an allowed
/// job: the runner is stopped (sandbox killed, GitHub runner removed), and
/// the allowed job gets a fresh runner. An undecided job is adopted instead.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_job_on_an_allowed_jobs_runner_stops_it() {
	let (github_url, github) = fake_github().await;
	let h = harness_with(|config| config.ci_github_api = github_url).await;
	super::spawn_controller(h.state.clone());
	configure(&h).await;
	h.store
		.update_ci_account(1, |account| {
			account.public.enabled = true;
			account.public.users = vec!["alice".into()];
		})
		.await
		.unwrap();
	github.lock().actor = "alice".into();
	deliver(&h, "workflow_job", &payload("queued", 20, &[TEMPLATE_LABEL], None, false)).await;
	eventually("the allowed job's runner", || async { h.fake.lock().processes.len() == 1 }).await;
	let first = h
		.store
		.ci_job(20)
		.await
		.unwrap()
		.unwrap()
		.sandbox_id
		.unwrap();
	{
		let fake = h.fake.lock();
		let gate = &fake.processes[0].1.envs["VMON_CI_GATE"];
		assert!(gate.contains("repo='acme/app'"), "{gate}");
		assert!(gate.contains("mode='users'") && gate.contains("users='alice'"), "{gate}");
	}
	github.lock().actor = "mallory".into();
	let stranger = payload("queued", 21, &[TEMPLATE_LABEL], None, false);
	deliver(&h, "workflow_job", &stranger).await;
	eventually("the stranger refused", || async { job_state(&h, 21).await == JobState::Refused })
		.await;

	let stolen = payload("in_progress", 21, &[TEMPLATE_LABEL], Some("vmon-20-1"), false);
	deliver(&h, "workflow_job", &stolen).await;
	eventually("the stolen runner's sandbox killed", || async {
		h.fake.lock().kills.contains(&first)
	})
	.await;
	eventually("the allowed job's fresh runner", || async { h.fake.lock().processes.len() == 2 })
		.await;
	let job20 = h.store.ci_job(20).await.unwrap().unwrap();
	assert_eq!(job20.runner.as_deref(), Some("vmon-20-2"));
	assert_ne!(job20.sandbox_id.as_deref(), Some(first.as_str()));
	let job21 = h.store.ci_job(21).await.unwrap().unwrap();
	assert_eq!(job21.state, JobState::Refused);
	assert!(job21.reason.as_deref().unwrap().contains("vmon-20-1"), "{:?}", job21.reason);
	eventually("the stolen GitHub runner removed", || async {
		github.lock().deleted.contains(&1001)
	})
	.await;
	eventually("the stolen runner forgotten", || async {
		h.store.ci_runner("vmon-20-1").await.unwrap().is_none()
	})
	.await;

	// A job whose `queued` webhook was lost (never decided) that starts on
	// the allowed job's new runner is adopted, not stopped; the allowed job
	// gets yet another runner.
	let second = h
		.store
		.ci_job(20)
		.await
		.unwrap()
		.unwrap()
		.sandbox_id
		.unwrap();
	let lost = payload("in_progress", 22, &[TEMPLATE_LABEL], Some("vmon-20-2"), false);
	deliver(&h, "workflow_job", &lost).await;
	let job22 = h.store.ci_job(22).await.unwrap().unwrap();
	assert_eq!(job22.state, JobState::Running);
	assert_eq!(job22.runner.as_deref(), Some("vmon-20-2"));
	assert_eq!(job22.sandbox_id.as_deref(), Some(second.as_str()));
	eventually("the allowed job's third runner", || async { h.fake.lock().processes.len() == 3 })
		.await;
	assert_eq!(h.store.ci_job(20).await.unwrap().unwrap().runner.as_deref(), Some("vmon-20-3"));
	assert!(!h.fake.lock().kills.contains(&second), "the adopted runner keeps its sandbox");
	h.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn webhooks_drive_runners_from_queued_to_teardown() {
	let (github_url, github) = fake_github().await;
	let h = harness_with(|config| config.ci_github_api = github_url).await;
	super::spawn_controller(h.state.clone());

	// Intake answers: no app → 503, bad signature → 401, ping → 200.
	let queued = payload("queued", 1, &["self-hosted", TEMPLATE_LABEL], None, true);
	assert_eq!(deliver(&h, "workflow_job", &queued).await.0, StatusCode::SERVICE_UNAVAILABLE);
	configure(&h).await;
	let (status, ..) = h
		.api
		.call_with_headers(
			"POST",
			"/ci/github/webhook",
			&[("x-github-event", "workflow_job"), ("x-hub-signature-256", "sha256=00")],
			Some(queued.clone()),
		)
		.await;
	assert_eq!(status, StatusCode::UNAUTHORIZED);
	assert_eq!(deliver(&h, "ping", &json!({"zen": "hi"})).await.0, StatusCode::OK);
	let foreign = payload("queued", 9, &["ubuntu-latest"], None, true);
	assert_eq!(deliver(&h, "workflow_job", &foreign).await.0, StatusCode::OK);
	assert!(h.store.ci_job(9).await.unwrap().is_none());

	// queued → a sandbox at the label's size and the runner process.
	assert_eq!(deliver(&h, "workflow_job", &queued).await.0, StatusCode::ACCEPTED);
	assert_eq!(deliver(&h, "workflow_job", &queued).await.0, StatusCode::ACCEPTED, "redelivery");
	eventually("the runner started", || async { !h.fake.lock().processes.is_empty() }).await;
	let job = h.store.ci_job(1).await.unwrap().unwrap();
	assert_eq!(job.state, JobState::Starting);
	let sandbox = job.sandbox_id.clone().unwrap();
	{
		let fake = h.fake.lock();
		assert_eq!(fake.creates.len(), 1, "one sandbox per runner");
		let create = &fake.creates[0];
		assert_eq!((create.vcpus, create.memory_mb, create.cold_boot), (2, 4096, true));
		let env: Vec<&str> = create.init.env_vars.keys().map(String::as_str).collect();
		assert_eq!(env, ["FROM_TEMPLATE", "SHARED"], "only the template's env, no secrets");
		let (target, process) = &fake.processes[0];
		assert_eq!(target, &sandbox);
		assert_eq!(process.user.as_deref(), Some("user"));
		assert_eq!(process.cwd.as_deref(), Some("/home/user/actions-runner"));
		assert_eq!(process.envs["VMON_CI_JITCONFIG"], "JIT-vmon-1-1");
		assert!(process.args[1].contains("./run.sh --jitconfig"), "{:?}", process.args);
		assert!(process.args[1].contains("ACTIONS_RUNNER_HOOK_JOB_STARTED"), "{:?}", process.args);
		assert!(!process.args.concat().contains("JIT-"), "the JIT config stays out of argv");
		let gate = &process.envs["VMON_CI_GATE"];
		assert!(gate.contains("repo='acme/app'") && gate.contains("mode='private'"), "{gate}");
	}
	{
		let github = github.lock();
		let (repo, body) = &github.jit[0];
		assert_eq!(repo, "acme/app");
		assert_eq!(body["name"], "vmon-1-1");
		assert_eq!(body["labels"], json!([TEMPLATE_LABEL]));
	}
	let row = h.store.sandbox(&sandbox).await.unwrap().unwrap();
	assert_eq!(row.metadata["vmon.ci.job"], "1");
	assert_eq!(row.metadata["vmon.ci.runner"], "vmon-1-1");
	assert_eq!(row.metadata["vmon.ci.repo"], "acme/app");

	// in_progress → running, and the sandbox may use the job's cache scope.
	let running =
		payload("in_progress", 1, &["self-hosted", TEMPLATE_LABEL], Some("vmon-1-1"), true);
	deliver(&h, "workflow_job", &running).await;
	assert_eq!(job_state(&h, 1).await, JobState::Running);
	let kv = &h.state.cluster.kv;
	eventually("the sandbox's cache grant", || async {
		index::grant(kv, &sandbox)
			.await
			.unwrap()
			.is_some_and(|grant| grant.job_id == Some(1) && grant.scope.is_some())
	})
	.await;
	let grant = index::grant(kv, &sandbox).await.unwrap().unwrap();
	assert_eq!(grant.runner, "vmon-1-1");
	let scope = grant.scope.unwrap();
	assert_eq!((scope.repo_id, scope.repo.as_str()), (77, "acme/app"));
	assert_eq!(scope.write, "refs/heads/main");
	assert_eq!(scope.read, ["refs/heads/main"]);
	// completed → the sandbox is killed and its grant goes.
	let done = payload("completed", 1, &["self-hosted", TEMPLATE_LABEL], Some("vmon-1-1"), true);
	deliver(&h, "workflow_job", &done).await;
	eventually("the sandbox killed", || async { h.fake.lock().kills.contains(&sandbox) }).await;
	eventually("the runner forgotten", || async {
		h.store.ci_runner("vmon-1-1").await.unwrap().is_none()
	})
	.await;
	assert_eq!(job_state(&h, 1).await, JobState::Completed);
	assert!(github.lock().deleted.contains(&1001), "the GitHub runner is removed");
	eventually("the grant removed", || async {
		index::grant(kv, &sandbox).await.unwrap().is_none()
	})
	.await;

	// Refusals: unknown size, public repository without a policy.
	deliver(&h, "workflow_job", &payload("queued", 2, &["vmon-huge"], None, true)).await;
	let refused = h.store.ci_job(2).await.unwrap().unwrap();
	assert_eq!(refused.state, JobState::Refused);
	assert!(refused.reason.unwrap().contains("unknown size 'vmon-huge'"));
	deliver(&h, "workflow_job", &payload("queued", 3, &[TEMPLATE_LABEL], None, false)).await;
	eventually("the public job refused", || async { job_state(&h, 3).await == JobState::Refused })
		.await;
	let public = h.store.ci_job(3).await.unwrap().unwrap();
	assert!(
		public
			.reason
			.unwrap()
			.contains("public repositories are off")
	);
	// Allowed users: both actors must be listed.
	github.lock().actor = "mallory".into();
	h.store
		.update_ci_account(1, |account| {
			account.public.enabled = true;
			account.public.users = vec!["alice".into()];
		})
		.await
		.unwrap();
	deliver(&h, "workflow_job", &payload("queued", 5, &[TEMPLATE_LABEL], None, false)).await;
	eventually("the stranger's job refused", || async {
		job_state(&h, 5).await == JobState::Refused
	})
	.await;
	assert!(
		h.store
			.ci_job(5)
			.await
			.unwrap()
			.unwrap()
			.reason
			.unwrap()
			.contains("@mallory")
	);

	// debug + failure → held, sandbox kept.
	let debug_label = "vmon-small/from=my-tpl/debug";
	deliver(&h, "workflow_job", &payload("queued", 4, &[debug_label], None, true)).await;
	eventually("the debug runner started", || async { h.fake.lock().processes.len() == 2 }).await;
	let held_sandbox = h
		.store
		.ci_job(4)
		.await
		.unwrap()
		.unwrap()
		.sandbox_id
		.unwrap();
	deliver(&h, "workflow_job", &payload("in_progress", 4, &[debug_label], Some("vmon-4-1"), true))
		.await;
	let mut failed = payload("completed", 4, &[debug_label], Some("vmon-4-1"), true);
	failed["workflow_job"]["conclusion"] = json!("failure");
	deliver(&h, "workflow_job", &failed).await;
	let held = h.store.ci_job(4).await.unwrap().unwrap();
	assert_eq!(held.state, JobState::Held);
	assert!(held.held_until.is_some());
	assert_eq!(h.store.ci_runner("vmon-4-1").await.unwrap().unwrap().state, RunnerState::Held);
	tokio::time::sleep(std::time::Duration::from_secs(2)).await;
	assert!(!h.fake.lock().kills.contains(&held_sandbox), "held sandboxes stay");

	// The admin API reports it all.
	let headers = [("x-admin-token", ADMIN)];
	let (status, overview, _) = h
		.api
		.call_with_headers("GET", "/admin/ci", &headers, None)
		.await;
	assert_eq!(status, StatusCode::OK, "{overview}");
	assert_eq!(overview["stats"]["jobs"], 5);
	assert_eq!(overview["stats"]["refused"], 3);
	assert_eq!(overview["accounts"][0]["team"]["id"], h.team.id.as_str());
	let problems = overview["problems"].to_string();
	assert!(problems.contains("cannot resolve the CI template 'ci'"), "{problems}");
	let (_, page, next) = h
		.api
		.call_with_headers("GET", "/admin/ci/jobs?state=refused&limit=2", &headers, None)
		.await;
	assert_eq!(page["jobs"].as_array().unwrap().len(), 2);
	assert_eq!(page["jobs"][0]["jobId"], 5, "newest first");
	assert_eq!(next["x-next-token"], "3");
	let (_, detail, _) = h
		.api
		.call_with_headers("GET", "/admin/ci/jobs/1", &headers, None)
		.await;
	assert_eq!(detail["state"], "completed");
	assert_eq!(detail["size"], "vmon-small");
	assert_eq!(detail["from"], "my-tpl");
	assert!(detail["events"].as_array().unwrap().len() >= 3, "{detail}");
	let (status, ..) = h
		.api
		.call_with_headers("GET", "/admin/ci/jobs/4/logs", &headers, None)
		.await;
	assert_ne!(status, StatusCode::CONFLICT, "a held job's log is available");
	let (status, ..) = h.api.call_with_headers("GET", "/admin/ci", &[], None).await;
	assert_eq!(status, StatusCode::UNAUTHORIZED);
	h.finish().await;
}

/// Registers a ready macOS template `alias` for the harness team and gives the
/// node macOS slots.
async fn macos_template(h: &Harness, alias: &str) {
	let build_id = uuid::Uuid::new_v4().to_string();
	let registered = h
		.store
		.register_build(&RegisterBuild {
			team_id: &h.team.id,
			namespace: &h.team.slug,
			alias,
			new_template_id: "tpl0000000000000000m",
			build_id: &build_id,
			tags: &["default".to_owned()],
			vcpus: 2,
			memory_mb: 512,
			disk_mb: 2048,
			min_free_disk_mb: None,
			max_concurrent_builds: 10,
		})
		.await
		.unwrap();
	assert!(matches!(registered, RegisterOutcome::Registered { .. }), "{registered:?}");
	let artifact = ArtifactInfo { guest_os: GuestOs::Macos, ..artifact(&build_id) };
	assert!(
		h.store
			.finish_build_ready(&build_id, &artifact)
			.await
			.unwrap()
	);
	h.cluster
		.kv
		.put(&art_key(&build_id, artifact.node_id), serde_json::to_vec(&artifact).unwrap(), None)
		.await
		.unwrap();
	h.cluster
		.update_meta(|meta| meta.node.as_mut().unwrap().macos_slots = 2);
	eventually("the macOS slots in gossip", || async {
		h.state
			.node_members()
			.iter()
			.any(|(_, meta)| meta.node.as_ref().is_some_and(|node| node.macos_slots == 2))
	})
	.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn macos_jobs_run_only_on_macos_templates() {
	let (github_url, _github) = fake_github().await;
	let h = harness_with(|config| {
		config.ci_github_api = github_url;
		config.ci_macos_template = "mac-tpl".into();
	})
	.await;
	super::spawn_controller(h.state.clone());
	configure(&h).await;
	macos_template(&h, "mac-tpl").await;

	// Each system's size with the other system's template: refused, no sandbox.
	for (job_id, label, reason) in [
		(
			30,
			"vmon-macos/from=my-tpl",
			"template 'my-tpl' is a Linux build, but the sandbox needs a macOS guest",
		),
		(
			31,
			"vmon-small/from=mac-tpl",
			"template 'mac-tpl' is a macOS build, but the sandbox needs a Linux guest",
		),
	] {
		deliver(&h, "workflow_job", &payload("queued", job_id, &[label], None, true)).await;
		eventually("the job refused", || async { job_state(&h, job_id).await == JobState::Refused })
			.await;
		let job = h.store.ci_job(job_id).await.unwrap().unwrap();
		assert_eq!(job.reason.as_deref(), Some(reason));
	}
	assert_eq!(h.fake.lock().creates.len(), 0, "a refused job gets no sandbox");

	// Without `from=` the macOS default template; the runner starts as its
	// default user and from that user's home.
	let labels = ["self-hosted", "macos", "arm64", "vmon-macos"];
	deliver(&h, "workflow_job", &payload("queued", 32, &labels, None, true)).await;
	eventually("the macOS runner started", || async { !h.fake.lock().processes.is_empty() }).await;
	for (job_id, from, template) in [(31, json!("mac-tpl"), "mac-tpl"), (32, Value::Null, "mac-tpl")]
	{
		let path = format!("/admin/ci/jobs/{job_id}");
		let headers = [("x-admin-token", ADMIN)];
		let (_, job, _) = h.api.call_with_headers("GET", &path, &headers, None).await;
		assert_eq!((&job["from"], &job["template"]), (&from, &json!(template)), "{job}");
	}
	{
		let fake = h.fake.lock();
		assert_eq!(fake.creates.len(), 1);
		let create = &fake.creates[0];
		// Every core of the fake node's Mac, within the team's limit.
		assert_eq!((create.vcpus, create.memory_mb), (8, 8192));
		let (_, process) = &fake.processes[0];
		// The agent refuses a missing directory: a template without the runner
		// fails the job instead of looping.
		assert_eq!(
			(process.user.as_deref(), process.cwd.as_deref()),
			(None, Some("~/actions-runner"))
		);
		let command = process.args.concat();
		assert!(command.ends_with("exec ./run.sh --jitconfig \"$c\""), "{command}");
		assert!(!command.contains("JIT-"), "the JIT config stays out of argv");
		assert_eq!(process.envs["VMON_CI_JITCONFIG"], "JIT-vmon-32-1");
		let gate = &process.envs["VMON_CI_GATE"];
		assert!(gate.contains("/sbin/halt -q"), "{gate}");
		for linux_only in ["/home/", "/proc"] {
			assert!(!command.contains(linux_only) && !gate.contains(linux_only), "{command}");
		}
	}
	h.finish().await;
}

/// Whoever holds the sandbox marked as a runner's receives the job with its
/// secrets: creates may not set the mark, and one that has it anyway counts
/// only in the team the job belongs to.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn another_teams_sandbox_never_receives_a_job() {
	let (github_url, _github) = fake_github().await;
	let h = harness_with(|config| config.ci_github_api = github_url).await;
	configure(&h).await;

	let marked = json!({"templateID": "my-tpl", "metadata": {"vmon.ci.runner": "vmon-1-1"}});
	let (status, refused, _) = h
		.api
		.call("POST", "/v2/sandboxes", Some(marked.clone()))
		.await;
	assert_eq!(status, StatusCode::BAD_REQUEST, "{refused}");
	let (status, created, _) = h
		.api
		.call("POST", "/v2/sandboxes", Some(json!({"templateID": "my-tpl"})))
		.await;
	assert_eq!(status, StatusCode::CREATED, "{created}");
	let foreign = created["sandboxID"].as_str().unwrap().to_owned();
	edit_record(&h, &format!("db/sandbox/{foreign}"), |row| {
		row["metadata"] = marked["metadata"].clone();
	})
	.await;

	let team = h
		.store
		.create_team("Other", TeamLimits::default())
		.await
		.unwrap();
	assert!(
		h.store
			.set_template_public(&h.template_id, true)
			.await
			.unwrap()
	);
	h.store
		.update_ci_account(1, |account| account.team_id = Some(team.id.clone()))
		.await
		.unwrap();
	super::spawn_controller(h.state.clone());
	let label = format!("vmon-small/from={}", h.template_id);
	deliver(&h, "workflow_job", &payload("queued", 1, &[&label], None, true)).await;
	eventually("the runner started", || async { !h.fake.lock().processes.is_empty() }).await;
	assert_ne!(h.fake.lock().processes[0].0, foreign);
	h.finish().await;
}

/// Rewrites the stored record at `key`, as time or another driver would.
async fn edit_record(h: &Harness, key: &str, edit: impl FnOnce(&mut Value)) {
	let entry = h.cluster.kv.get(key).await.unwrap().unwrap();
	let mut record: Value = serde_json::from_slice(&entry.value).unwrap();
	edit(&mut record);
	h.cluster
		.kv
		.put(key, serde_json::to_vec(&record).unwrap(), None)
		.await
		.unwrap();
}

/// Publishes `used` of the node's macOS slots as taken.
async fn use_macos_slots(h: &Harness, used: u32) {
	h.cluster
		.update_meta(move |meta| meta.node.as_mut().unwrap().macos_used = used);
	eventually("the macOS slots in gossip", || async {
		h.state.node_members().iter().any(|(_, meta)| {
			meta
				.node
				.as_ref()
				.is_some_and(|node| node.macos_used == used)
		})
	})
	.await;
}

fn hours_ago(hours: i64) -> Value {
	json!(store::now() - chrono::Duration::hours(hours))
}

/// The 6 hours of a job start with its sandbox, not while it waits for a
/// Mac's slot, nor when a later claim adopts it; a job that never gets one
/// fails after 24 hours.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn waiting_for_a_slot_is_not_runtime() {
	let (github_url, _github) = fake_github().await;
	let h = harness_with(|config| {
		config.ci_github_api = github_url;
		config.ci_macos_template = "mac-tpl".into();
	})
	.await;
	super::spawn_controller(h.state.clone());
	configure(&h).await;
	macos_template(&h, "mac-tpl").await;
	use_macos_slots(&h, 2).await;

	deliver(&h, "workflow_job", &payload("queued", 40, &["vmon-macos"], None, true)).await;
	eventually("the job waiting", || async { job_state(&h, 40).await == JobState::Waiting }).await;
	use_macos_slots(&h, 0).await;
	edit_record(&h, "db/ci_runner/vmon-40-1", |runner| {
		runner["created_at"] = hours_ago(7);
		runner["next_try_at"] = Value::Null;
	})
	.await;
	eventually("the runner started", || async { !h.fake.lock().processes.is_empty() }).await;
	eventually("the runner idle", || async {
		let runner = h.store.ci_runner("vmon-40-1").await.unwrap().unwrap();
		runner.state == RunnerState::Idle
	})
	.await;
	let runner = h.store.ci_runner("vmon-40-1").await.unwrap().unwrap();
	let sandbox = runner.sandbox_id.unwrap();
	let started_at = h.store.sandbox(&sandbox).await.unwrap().unwrap().started_at;
	assert_eq!(runner.created_at, started_at);
	// The leader failed between the create and recording it.
	edit_record(&h, "db/ci_runner/vmon-40-1", |runner| {
		runner["state"] = json!("creating");
		runner["sandbox_id"] = Value::Null;
		runner["created_at"] = hours_ago(7);
	})
	.await;
	eventually("the sandbox adopted", || async { h.fake.lock().processes.len() == 2 }).await;
	let runner = h.store.ci_runner("vmon-40-1").await.unwrap().unwrap();
	assert_eq!((runner.sandbox_id, runner.created_at), (Some(sandbox), started_at));
	assert_eq!(h.fake.lock().kills, [] as [String; 0]);

	use_macos_slots(&h, 2).await;
	deliver(&h, "workflow_job", &payload("queued", 41, &["vmon-macos"], None, true)).await;
	eventually("the job waiting", || async { job_state(&h, 41).await == JobState::Waiting }).await;
	edit_record(&h, &format!("db/ci_job/{:020}", 41), |job| job["waiting_since"] = hours_ago(25))
		.await;
	eventually("the job failed", || async { job_state(&h, 41).await == JobState::Failed }).await;
	let job = h.store.ci_job(41).await.unwrap().unwrap();
	assert_eq!(job.reason.as_deref(), Some("no capacity for the job within 24 hours"));
	assert_eq!(job.provisions, 1, "no fresh runner waits again");
	h.finish().await;
}

/// A macOS template whose runner starts but never takes the job fails it
/// after three runners instead of holding a slot forever.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_macos_runner_that_never_takes_its_job_fails_it() {
	let (github_url, _github) = fake_github().await;
	let h = harness_with(|config| {
		config.ci_github_api = github_url;
		config.ci_macos_template = "mac-tpl".into();
	})
	.await;
	super::spawn_controller(h.state.clone());
	configure(&h).await;
	macos_template(&h, "mac-tpl").await;

	deliver(&h, "workflow_job", &payload("queued", 45, &["vmon-macos"], None, true)).await;
	for n in 1..=3 {
		let name = format!("vmon-45-{n}");
		eventually("the runner idle", || async {
			h.store
				.ci_runner(&name)
				.await
				.unwrap()
				.is_some_and(|runner| runner.state == RunnerState::Idle)
		})
		.await;
		edit_record(&h, &format!("db/ci_runner/{name}"), |runner| {
			runner["idle_since"] = hours_ago(1);
		})
		.await;
	}
	eventually("the job failed", || async { job_state(&h, 45).await == JobState::Failed }).await;
	assert_eq!(h.fake.lock().creates.len(), 3);
	h.finish().await;
}

/// A job or runner record a newer driver wrote does not stop the others.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unreadable_ci_records_do_not_stop_the_others() {
	let (github_url, _github) = fake_github().await;
	let h = harness_with(|config| config.ci_github_api = github_url).await;
	configure(&h).await;
	for job_id in [50, 51] {
		let queued = payload("queued", job_id, &[TEMPLATE_LABEL], None, true);
		deliver(&h, "workflow_job", &queued).await;
	}
	edit_record(&h, &format!("db/ci_job/{:020}", 50), |job| {
		job["spec"]["size"] = json!("vmon-future");
	})
	.await;
	h.cluster
		.kv
		.put("db/ci_runner/vmon-99-1", b"{}".to_vec(), None)
		.await
		.unwrap();
	super::spawn_controller(h.state.clone());
	eventually("the other job's runner started", || async { !h.fake.lock().processes.is_empty() })
		.await;
	assert_eq!(h.fake.lock().processes[0].1.envs["VMON_CI_JITCONFIG"], "JIT-vmon-51-1");
	h.finish().await;
}

/// The cache admin API: per-repository totals, one repository's entries
/// (case-insensitive name, newest used first, holders), prefix deletes, and
/// 404 for repositories without entries.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cache_admin_api_lists_and_deletes_entries() {
	let h = harness_with(|_| {}).await;
	let kv = &h.state.cluster.kv;
	let node = vmon_cluster::NodeId(3);
	let scope = CacheScope {
		repo_id: 77,
		repo:    "acme/app".into(),
		write:   "refs/heads/main".into(),
		read:    vec!["refs/heads/main".into()],
	};
	for (n, key) in ["cargo-linux-a", "cargo-linux-b", "npm-a"]
		.into_iter()
		.enumerate()
	{
		let Reserved::New(row) = index::reserve(kv, &scope, key, "v1", 1, node, store::now())
			.await
			.unwrap()
		else {
			panic!("{key} exists");
		};
		let entry = vmon_node::ci_cache::records::entry_key(77, &scope.write, key, "v1");
		let digest = format!("{:064x}", n + 1);
		let size = 100 * (n as u64 + 1);
		let at = store::now() + chrono::Duration::seconds(n as i64);
		index::finalize(kv, &entry, &digest, size, node, at)
			.await
			.unwrap()
			.unwrap();
		assert_eq!(row.key, key);
	}
	let headers = [("x-admin-token", ADMIN)];
	let (status, list, _) = h
		.api
		.call_with_headers("GET", "/admin/ci/caches", &headers, None)
		.await;
	assert_eq!(status, StatusCode::OK, "{list}");
	assert_eq!(list["repos"][0]["repoId"], 77);
	assert_eq!(list["repos"][0]["entries"], 3);
	assert_eq!(list["repos"][0]["sizeBytes"], 600);
	assert_eq!(list["repos"][0]["budgetBytes"], index::REPO_BUDGET);

	let (status, detail, _) = h
		.api
		.call_with_headers("GET", "/admin/ci/caches/ACME/App", &headers, None)
		.await;
	assert_eq!(status, StatusCode::OK, "{detail}");
	assert_eq!(detail["repo"]["repo"], "acme/app");
	assert_eq!(detail["entries"][0]["key"], "npm-a", "newest used first");
	assert_eq!(detail["entries"][0]["state"], "ready");
	assert_eq!(detail["entries"][0]["holders"], json!([node.to_string()]));
	assert_eq!(detail["entries"][0]["scope"], "refs/heads/main");

	let (status, deleted, _) = h
		.api
		.call_with_headers("DELETE", "/admin/ci/caches/acme/app?keyPrefix=cargo-", &headers, None)
		.await;
	assert_eq!(status, StatusCode::OK, "{deleted}");
	assert_eq!(deleted, json!({ "deleted": 2, "freedBytes": 300 }));
	let left = index::entries(kv, Some(77)).await.unwrap();
	assert_eq!(left.iter().map(|row| row.key.as_str()).collect::<Vec<_>>(), ["npm-a"]);

	let (status, missing, _) = h
		.api
		.call_with_headers("GET", "/admin/ci/caches/acme/other", &headers, None)
		.await;
	assert_eq!(status, StatusCode::NOT_FOUND);
	assert_eq!(missing["error_code"], "not_found");
	h.finish().await;
}

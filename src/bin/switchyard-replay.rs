//! Store recordings from the proxy, and replay them against a new service.
use axum::{
    Router,
    body::{Body, to_bytes},
    extract::{Request, State},
    http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header},
    response::Response,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use reqwest::{Client, Url};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap},
    fs::{self, File, OpenOptions},
    io::Write,
    process::ExitCode,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use switchyard_proxy::{
    redact::Redactor,
    replay::{self, Answer, MAX_BODY, Message, Problem, Rules, Session},
};
use tokio::net::{TcpListener, TcpStream};

const USAGE: &str = "\
Record real traffic once, then check a new service against it.

switchyard-replay record --out FILE [options]
  Receive recordings from a proxy whose CAPTURE_URL points here.
  --listen ADDRESS       Address to listen on (default 127.0.0.1:7070)
  --redact NAME[,NAME]   Replace these JSON keys, query parameters and form fields

switchyard-replay run --recordings FILE --target URL [options]
  Send recorded requests to the service and compare its answers. Exits with 0
  when everything matches, 1 on differences and 2 when the run could not start.
  --upstream HOP=ADDRESS Answer calls to this upstream from the recordings (repeatable)
  --entry HOP            PROXY_NAME of the proxy clients call (default edge)
  --rules FILE           Differences that a person has accepted, as JSON
  --header 'NAME: VALUE' Add a header to each request, such as test credentials (repeatable)
  --allow-writes         Also send methods other than GET, HEAD and OPTIONS
  --report FILE          Write a JSON report
  --include-bodies       Put recorded and actual response bodies in the report
  --timeout-ms N         Limit for each request (default 10000)
  --settle-ms N          Wait for late upstream calls at the end (default 500)
";

type Flags = HashMap<String, Vec<String>>;

fn flags(args: &[String], values: &[&str], switches: &[&str]) -> Result<Flags, String> {
    let mut flags = Flags::new();
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        let value = if switches.contains(&arg.as_str()) {
            String::new()
        } else if values.contains(&arg.as_str()) {
            args.next()
                .ok_or_else(|| format!("{arg} needs a value"))?
                .clone()
        } else {
            return Err(format!("unknown option {arg}"));
        };
        let given = flags.entry(arg.clone()).or_default();
        if !given.is_empty() && !["--upstream", "--header", "--redact"].contains(&arg.as_str()) {
            return Err(format!("{arg} was given twice"));
        }
        given.push(value);
    }
    Ok(flags)
}

fn one<'a>(flags: &'a Flags, name: &str) -> Option<&'a str> {
    flags.get(name).map(|values| values[0].as_str())
}

fn required<'a>(flags: &'a Flags, name: &str) -> Result<&'a str, String> {
    one(flags, name).ok_or_else(|| format!("{name} is required"))
}

fn millis(flags: &Flags, name: &str, fallback: u64) -> Result<Duration, String> {
    let value = match one(flags, name) {
        Some(raw) => raw
            .parse()
            .map_err(|_| format!("{name} must be a number of milliseconds"))?,
        None => fallback,
    };
    Ok(Duration::from_millis(value))
}

fn read(path: &str) -> Result<String, String> {
    fs::read_to_string(path).map_err(|e| format!("cannot read {path}: {e}"))
}

async fn bind(address: &str) -> Result<TcpListener, String> {
    TcpListener::bind(address)
        .await
        .map_err(|e| format!("cannot listen on {address}: {e}"))
}

#[tokio::main]
async fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let result = match args.first().map(String::as_str) {
        Some("record") => record(&args[1..]).await,
        Some("run") => run(&args[1..]).await,
        Some("help" | "--help" | "-h") => {
            print!("{USAGE}");
            return ExitCode::SUCCESS;
        }
        _ => Err("expected record or run. See --help".into()),
    };
    result.unwrap_or_else(|error| {
        eprintln!("switchyard-replay: {error}");
        ExitCode::from(2)
    })
}

/// Open a file that only its owner can read, also when it already exists.
fn private(path: &str, options: &mut OpenOptions) -> Result<File, String> {
    options.create(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(options, 0o600);
    let open = || {
        let file = options.open(path)?;
        #[cfg(unix)]
        file.set_permissions(std::os::unix::fs::PermissionsExt::from_mode(0o600))?;
        Ok(file)
    };
    open().map_err(|e: std::io::Error| format!("cannot open {path}: {e}"))
}

struct Recorder {
    redactor: Redactor,
    /// The file and how many recordings were stored.
    out: Mutex<(File, usize)>,
}

async fn record(args: &[String]) -> Result<ExitCode, String> {
    let flags = flags(args, &["--out", "--listen", "--redact"], &[])?;
    let path = required(&flags, "--out")?;
    let file = private(path, OpenOptions::new().append(true))?;
    let names = flags.get("--redact").into_iter().flatten();
    let names = names.flat_map(|list| list.split(','));
    let names = names.map(|n| n.trim().to_owned()).filter(|n| !n.is_empty());
    let recorder = Arc::new(Recorder {
        redactor: Redactor::new(names),
        out: Mutex::new((file, 0)),
    });
    let listener = bind(one(&flags, "--listen").unwrap_or("127.0.0.1:7070")).await?;
    eprintln!(
        "recording to {path}. Set CAPTURE_URL=http://{}/ on the proxy",
        listener.local_addr().map_err(|e| e.to_string())?
    );
    let router = Router::new().fallback(store).with_state(recorder.clone());
    axum::serve(listener, router)
        .with_graceful_shutdown(stopped())
        .await
        .map_err(|e| e.to_string())?;
    eprintln!("stored {} recordings", recorder.out.lock().unwrap().1);
    Ok(ExitCode::SUCCESS)
}

async fn stopped() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut term = signal(SignalKind::terminate()).unwrap();
        tokio::select! { _ = term.recv() => {}, _ = tokio::signal::ctrl_c() => {} }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await.unwrap();
}

async fn store(State(recorder): State<Arc<Recorder>>, req: Request) -> StatusCode {
    // Base64 adds a third, and a recording holds two bodies.
    let Ok(body) = to_bytes(req.into_body(), 3 * MAX_BODY).await else {
        return StatusCode::PAYLOAD_TOO_LARGE;
    };
    let cleaned = serde_json::from_slice(&body)
        .map_err(|e| e.to_string())
        .and_then(|mut fixture: Value| {
            recorder.redactor.fixture(&mut fixture)?;
            let line = fixture.to_string();
            replay::parse(&line).map(|_| line)
        });
    let line = match cleaned {
        Ok(line) => line,
        Err(reason) => {
            eprintln!("recording refused: {reason}");
            return StatusCode::UNPROCESSABLE_ENTITY;
        }
    };
    let mut out = recorder.out.lock().unwrap();
    let length = out.0.metadata().map(|m| m.len());
    if let Err(e) = out.0.write_all(format!("{line}\n").as_bytes()) {
        // Half a line would spoil the next recording too.
        let _ = length.and_then(|length| out.0.set_len(length));
        eprintln!("cannot store a recording: {e}");
        return StatusCode::INTERNAL_SERVER_ERROR;
    }
    out.1 += 1;
    StatusCode::NO_CONTENT
}

/// State shared by the replay loop and the recorded upstreams.
struct Stage {
    rules: Rules,
    sessions: Vec<Session>,
    by_id: HashMap<String, usize>,
    current: Option<usize>,
    /// Calls that arrived before the first request, such as startup checks.
    early: usize,
}

async fn upstream(
    State((stage, hop)): State<(Arc<Mutex<Stage>>, Arc<str>)>,
    req: Request,
) -> Response {
    let (parts, body) = req.into_parts();
    let refuse = |status: StatusCode, reason: &'static str| {
        let mut response = Response::new(Body::from(reason));
        *response.status_mut() = status;
        response
    };
    let Ok(body) = to_bytes(body, MAX_BODY).await else {
        return refuse(StatusCode::PAYLOAD_TOO_LARGE, "body too large to replay\n");
    };
    let request = message(&parts.headers, body.into());
    let target = parts.uri.path_and_query().map_or("/", |t| t.as_str());
    let mut stage = stage.lock().unwrap();
    let Stage {
        rules,
        sessions,
        by_id,
        current,
        early,
    } = &mut *stage;
    // Requests run one at a time, so a call without a known ID belongs to the
    // current one. A known ID also places calls that arrive late.
    let id = parts.headers.get("x-request-id");
    let index = id
        .and_then(|v| by_id.get(v.to_str().ok()?).copied())
        .or(*current);
    let Some(index) = index else {
        *early += 1;
        return refuse(StatusCode::BAD_GATEWAY, "the replay has not started\n");
    };
    let method = parts.method.as_str();
    let Some(call) = sessions[index].answer(rules, &hop, method, target, &request) else {
        return refuse(
            StatusCode::BAD_GATEWAY,
            "no recorded answer for this call\n",
        );
    };
    let mut response = Response::new(Body::from(call.response.body.clone()));
    *response.status_mut() = StatusCode::from_u16(call.status).unwrap_or(StatusCode::BAD_GATEWAY);
    add_headers(response.headers_mut(), &call.response);
    response
}

fn message(headers: &HeaderMap, body: Vec<u8>) -> Message {
    // The proxy records values in the same way.
    let text = |value: &HeaderValue| String::from_utf8_lossy(value.as_bytes()).into_owned();
    Message {
        content_type: headers.get(header::CONTENT_TYPE).map(text),
        encoding: headers.get(header::CONTENT_ENCODING).map(text),
        headers: headers
            .iter()
            .map(|(name, value)| (name.to_string(), text(value)))
            .collect(),
        selected: Vec::new(),
        body,
    }
}

fn add_headers(headers: &mut HeaderMap, message: &Message) {
    for (name, value) in message.all_headers() {
        if let (Ok(name), Ok(value)) = (
            name.parse::<HeaderName>(),
            HeaderValue::from_bytes(value.as_bytes()),
        ) {
            headers.append(name, value);
        }
    }
}

fn origin(raw: &str) -> Result<Url, String> {
    Url::parse(raw)
        .ok()
        .filter(|u| {
            matches!(u.scheme(), "http" | "https")
                && u.path() == "/"
                && u.query().is_none()
                && u.fragment().is_none()
                && u.username().is_empty()
                && u.password().is_none()
        })
        .ok_or_else(|| "--target must be an origin such as http://localhost:6000".into())
}

/// The service may still be starting, so keep trying for ten seconds.
async fn reachable(target: &Url) -> Result<(), String> {
    let host = target
        .host_str()
        .unwrap_or_default()
        .trim_matches(['[', ']']);
    let address = (host, target.port_or_known_default().unwrap_or(80));
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let attempt = tokio::time::timeout(Duration::from_secs(2), TcpStream::connect(address));
        match attempt.await {
            Ok(Ok(_)) => return Ok(()),
            _ if Instant::now() > deadline => return Err(format!("cannot connect to {target}")),
            _ => tokio::time::sleep(Duration::from_millis(100)).await,
        }
    }
}

async fn send(
    client: &Client,
    origin: &Url,
    entry: &replay::Exchange,
    extra: &HeaderMap,
) -> Answer {
    let url = format!("{}{}", origin.origin().ascii_serialization(), entry.target);
    let method = entry.method.parse().map_err(|_| "invalid method")?;
    let mut headers = HeaderMap::new();
    add_headers(&mut headers, &entry.request);
    headers.insert(
        "x-request-id",
        entry.id.parse().map_err(|_| "invalid request ID")?,
    );
    for name in extra.keys() {
        headers.remove(name);
    }
    for (name, value) in extra {
        headers.append(name, value.clone());
    }
    let explain = |e: reqwest::Error| {
        let reason = if e.is_timeout() {
            "timeout"
        } else if e.is_connect() {
            "connection refused or lost"
        } else {
            "broken response"
        };
        reason.to_owned()
    };
    let request = client.request(method, url).headers(headers);
    let response = request.body(entry.request.body.clone()).send();
    let mut response = response.await.map_err(explain)?;
    let status = response.status().as_u16();
    let headers = response.headers().clone();
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(explain)? {
        if body.len() + chunk.len() > MAX_BODY {
            return Err("response too large to compare".into());
        }
        body.extend_from_slice(&chunk);
    }
    Ok((status, message(&headers, body)))
}

async fn run(args: &[String]) -> Result<ExitCode, String> {
    let flags = flags(
        args,
        &[
            "--recordings",
            "--target",
            "--upstream",
            "--entry",
            "--rules",
            "--header",
            "--report",
            "--timeout-ms",
            "--settle-ms",
        ],
        &["--allow-writes", "--include-bodies"],
    )?;
    let path = required(&flags, "--recordings")?;
    let target = origin(required(&flags, "--target")?)?;
    let entry = one(&flags, "--entry").unwrap_or("edge");
    let bodies = flags.contains_key("--include-bodies");
    if bodies && !flags.contains_key("--report") {
        return Err("--include-bodies needs --report".into());
    }
    let settle = millis(&flags, "--settle-ms", 500)?;
    let mut upstreams = BTreeMap::new();
    for raw in flags.get("--upstream").into_iter().flatten() {
        let (hop, address) = raw
            .split_once('=')
            .ok_or("--upstream must look like tax=127.0.0.1:9001")?;
        if hop == entry || upstreams.insert(hop, address).is_some() {
            return Err(format!("--upstream {hop} is used twice"));
        }
    }
    let mut extra = HeaderMap::new();
    for raw in flags.get("--header").into_iter().flatten() {
        let parsed = raw.split_once(':').and_then(|(name, value)| {
            let name = name.trim().parse::<HeaderName>().ok()?;
            Some((name, value.trim().parse::<HeaderValue>().ok()?))
        });
        let (name, value) = parsed.ok_or("--header must look like 'Name: value'")?;
        extra.append(name, value);
    }
    let hops: Vec<&str> = upstreams.keys().copied().collect();
    let rules = match one(&flags, "--rules") {
        Some(file) => {
            let known: Vec<&str> = hops.iter().copied().chain([entry]).collect();
            Rules::parse(&read(file)?, &known).map_err(|e| format!("{file}: {e}"))?
        }
        None => Rules::default(),
    };
    let mut exchanges = Vec::new();
    for (i, line) in read(path)?.lines().enumerate() {
        if !line.trim().is_empty() {
            exchanges.push(replay::parse(line).map_err(|e| format!("{path}:{}: {e}", i + 1))?);
        }
    }
    let writes = flags.contains_key("--allow-writes");
    let plan = replay::plan(exchanges, entry, &hops, writes)?;
    let skipped = plan.skipped;
    if plan.sessions.is_empty() {
        print_skipped(&skipped);
        return Err(format!("{path} has no request to replay"));
    }
    let client = Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(millis(&flags, "--timeout-ms", 10000)?)
        .build()
        .map_err(|e| e.to_string())?;

    let ids = plan.sessions.iter().enumerate();
    let by_id = ids.map(|(i, s)| (s.entry.id.clone(), i)).collect();
    let entries: Vec<_> = plan.sessions.iter().map(|s| s.entry.clone()).collect();
    let stage = Arc::new(Mutex::new(Stage {
        rules,
        sessions: plan.sessions,
        by_id,
        current: None,
        early: 0,
    }));
    // Bound before the service is contacted, so it can start against them.
    for (hop, address) in upstreams {
        let listener = bind(address).await?;
        let state = (stage.clone(), Arc::from(hop));
        let router = Router::new().fallback(upstream).with_state(state);
        tokio::spawn(async move { axum::serve(listener, router).await });
    }
    reachable(&target).await?;
    let mut answers = Vec::new();
    for (i, entry) in entries.iter().enumerate() {
        stage.lock().unwrap().current = Some(i);
        answers.push(send(&client, &target, entry, &extra).await);
    }
    tokio::time::sleep(settle).await;

    let stage = stage.lock().unwrap();
    let results = stage.sessions.iter().zip(&answers);
    let failures: Vec<_> = results
        .map(|(session, answer)| (session, answer, session.verdict(&stage.rules, answer)))
        .filter(|(_, _, problems)| !problems.is_empty())
        .collect();
    let groups = group(&failures);
    let passed = answers.len() - failures.len();
    for (problems, members) in &groups {
        println!("FAIL {} x {}", members.len(), members[0].entry.method);
        for problem in problems {
            println!("     {problem}");
        }
        let example = &members[0].entry;
        let path = replay::path(&example.target);
        println!("     for example {path}, request ID {}", example.id);
    }
    println!("{passed} passed, {} failed", failures.len());
    print_skipped(&skipped);
    if stage.early > 0 {
        println!(
            "{} upstream calls came before the first request",
            stage.early
        );
    }
    if let Some(file) = one(&flags, "--report") {
        let failed: Vec<Value> = failures
            .iter()
            .map(|(session, answer, problems)| {
                let entry = &session.entry;
                let mut failure = json!({
                    "request_id": entry.id, "method": entry.method,
                    "path": replay::path(&entry.target), "problems": problems,
                });
                if bodies {
                    let actual = answer.as_ref().ok().map(|(_, m)| STANDARD.encode(&m.body));
                    failure["recorded_base64"] = STANDARD.encode(&entry.response.body).into();
                    failure["actual_base64"] = actual.into();
                }
                failure
            })
            .collect();
        let report = json!({
            "passed": passed, "failed": failures.len(), "skipped": skipped,
            "early_upstream_calls": stage.early, "failures": failed,
        });
        private(file, OpenOptions::new().write(true).truncate(true))?
            .write_all(format!("{report:#}\n").as_bytes())
            .map_err(|e| format!("cannot write {file}: {e}"))?;
    }
    Ok(ExitCode::from(u8::from(!failures.is_empty())))
}

fn print_skipped(skipped: &BTreeMap<&str, usize>) {
    for (reason, count) in skipped {
        println!("{count} skipped: {reason}");
    }
}

/// Failures with the same problems usually share a cause. Largest group first.
fn group<'a>(
    failures: &[(&'a Session, &Answer, Vec<Problem>)],
) -> Vec<(Vec<String>, Vec<&'a Session>)> {
    let mut groups: BTreeMap<(String, Vec<String>), Vec<&Session>> = BTreeMap::new();
    for (session, _, problems) in failures {
        let key = (
            session.entry.method.clone(),
            problems.iter().map(Problem::to_string).collect(),
        );
        groups.entry(key).or_default().push(session);
    }
    let mut groups: Vec<_> = groups.into_iter().map(|((_, p), s)| (p, s)).collect();
    groups.sort_by_key(|(_, members)| std::cmp::Reverse(members.len()));
    groups
}

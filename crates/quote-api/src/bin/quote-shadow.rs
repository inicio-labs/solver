//! `quote-shadow`: asks the solver's price API (`--old`) and a quote host
//! (`--new`) the same questions, round after round, and reports where their
//! answers differ (docs/quote-host-cutover.md).
//!
//! The quote host follows the solver a fraction of a second behind, and gets
//! prices in feed rounds rather than on every Binance change. So an answer
//! counts as the same when it matches the solver's with every number within
//! `--tolerance-bps`, and as **lag** when it matches (within that) one of the
//! solver's answers of the last [`RECENT`] rounds. An answer that is neither
//! **differs**. A question that differs three rounds in a row is
//! **persistent**; one that differs in more than a tenth of its last
//! [`WINDOW`] rounds (at least twenty) is **flapping**, and stays listed once
//! it was. Error answers are compared by status and error code (their
//! messages carry times).
//!
//! A swap-eta question is its route, pair, direction and size: its amounts
//! follow the price each round, and it stays one question.
//!
//! ```text
//! quote-shadow --old <url> --new <url> [--interval-ms 1000] [--duration-secs 0]
//!              [--sizes 1,10,100] [--tolerance-bps 50] [--min-answers 200]
//! ```
//!
//! A JSON summary goes to stdout every minute and at the end (after
//! `--duration-secs`, or on Ctrl-C / SIGTERM); each persistent difference is
//! printed with both answers and the time. The run fails (exit 1) if any
//! question was persistent or flapping, if the quote host could not be
//! reached, or if a route has fewer than `--min-answers` answers the solver
//! gave with status 200 (a run that compared nothing does not pass). Usage
//! errors exit 2.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, Context, Result};
use serde_json::{json, Value};

/// Solver answers of this many recent rounds count as lag.
const RECENT: usize = 3;
/// Rounds of a question that its flapping ratio is taken over.
const WINDOW: usize = 100;
/// Questions kept at most (pairs × directions × sizes × routes, and the
/// tokens): a pairs list that grows without end stops adding questions.
const MAX_QUESTIONS: usize = 5_000;
/// Questions asked at once, on each side.
const CONCURRENCY: usize = 8;

const USAGE: &str = "usage: quote-shadow --old <url> --new <url> [--interval-ms 1000] \
[--duration-secs 0] [--sizes 1,10,100] [--tolerance-bps 50] [--min-answers 200]";

#[derive(Debug)]
struct Args {
    old: String,
    new: String,
    interval: Duration,
    duration: Option<Duration>,
    /// Order sizes to ask `/v2/swap-eta` about, in whole tokens offered.
    sizes: Vec<f64>,
    /// How far apart two numbers may be and still be the same answer.
    tolerance_bps: f64,
    /// Answers with status 200 each route needs before the run can pass.
    min_answers: u64,
}

/// `Ok(None)` for `--help`.
fn parse_args(raw: impl IntoIterator<Item = String>) -> Result<Option<Args>> {
    let mut args = Args {
        old: String::new(),
        new: String::new(),
        interval: Duration::from_secs(1),
        duration: None,
        sizes: vec![1.0, 10.0, 100.0],
        tolerance_bps: 50.0,
        min_answers: 200,
    };
    let mut raw = raw.into_iter();
    while let Some(flag) = raw.next() {
        if flag == "--help" || flag == "-h" {
            return Ok(None);
        }
        let value = raw.next().ok_or_else(|| anyhow!("{flag} needs a value"))?;
        match flag.as_str() {
            "--old" => args.old = value.trim_end_matches('/').to_owned(),
            "--new" => args.new = value.trim_end_matches('/').to_owned(),
            "--interval-ms" => args.interval = Duration::from_millis(value.parse()?),
            "--duration-secs" => {
                let secs: u64 = value.parse()?;
                args.duration = (secs > 0).then(|| Duration::from_secs(secs));
            }
            "--sizes" => {
                args.sizes = value
                    .split(',')
                    .map(|size| size.trim().parse())
                    .collect::<Result<_, _>>()?;
            }
            "--tolerance-bps" => args.tolerance_bps = value.parse()?,
            "--min-answers" => args.min_answers = value.parse()?,
            _ => return Err(anyhow!("unknown flag {flag}")),
        }
    }
    for (name, url) in [("--old", &args.old), ("--new", &args.new)] {
        if !(url.starts_with("http://") || url.starts_with("https://")) {
            return Err(anyhow!("{name} must be an http:// or https:// URL"));
        }
    }
    Ok(Some(args))
}

/// An answer: its status (0: no answer) and its JSON, without the second it
/// was built in.
#[derive(Clone, Debug, PartialEq)]
struct Answer {
    status: u16,
    body: Value,
}

fn without_time(mut value: Value) -> Value {
    fn strip(value: &mut Value) {
        match value {
            Value::Object(map) => {
                map.remove("asOf");
                map.remove("as_of");
                map.values_mut().for_each(strip);
            }
            Value::Array(items) => items.iter_mut().for_each(strip),
            _ => {}
        }
    }
    strip(&mut value);
    value
}

/// The same value, numbers (and numbers in strings, as prices are) within
/// `tolerance_bps` of each other.
fn close(a: &Value, b: &Value, tolerance_bps: f64) -> bool {
    let number = |value: &Value| match value {
        Value::Number(number) => number.as_f64(),
        Value::String(text) => text.parse::<f64>().ok(),
        _ => None,
    };
    match (a, b) {
        (Value::Object(x), Value::Object(y)) => {
            x.len() == y.len()
                && x.iter().all(|(key, value)| {
                    y.get(key)
                        .is_some_and(|other| close(value, other, tolerance_bps))
                })
        }
        (Value::Array(x), Value::Array(y)) => {
            x.len() == y.len()
                && x.iter()
                    .zip(y)
                    .all(|(value, other)| close(value, other, tolerance_bps))
        }
        _ if a == b => true,
        _ => match (number(a), number(b)) {
            (Some(x), Some(y)) => {
                let scale = x.abs().max(y.abs());
                scale == 0.0 || (x - y).abs() / scale * 10_000.0 <= tolerance_bps
            }
            _ => false,
        },
    }
}

fn same(a: &Answer, b: &Answer, tolerance_bps: f64) -> bool {
    a.status == b.status && close(&a.body, &b.body, tolerance_bps)
}

async fn ask(client: &reqwest::Client, base: &str, path: &str) -> Answer {
    let response = client.get(format!("{base}{path}")).send().await;
    match response {
        Ok(response) => {
            let status = response.status().as_u16();
            let text = response.text().await.unwrap_or_default();
            let body = serde_json::from_str(&text).map_or(Value::String(text), without_time);
            // An error by its code: its message may carry a time.
            let body = match body.get("error") {
                Some(code) if status >= 400 => json!({ "error": code }),
                _ => body,
            };
            Answer { status, body }
        }
        Err(error) => Answer {
            status: 0,
            body: Value::String(error.to_string()),
        },
    }
}

/// One question to ask both sides: what it is (its history's key) and the
/// path this round.
#[derive(Clone, Debug, PartialEq)]
struct Ask {
    key: String,
    path: String,
}

impl Ask {
    fn plain(path: String) -> Self {
        Self {
            key: path.clone(),
            path,
        }
    }

    /// The route, for the per-route counts: the path without its query or
    /// its token.
    fn route(&self) -> &str {
        let route = self.path.split('?').next().unwrap_or(&self.path);
        if route.starts_with("/v1/price/") {
            "/v1/price"
        } else {
            route
        }
    }
}

/// The questions for this round: the pairs list, both directions of every
/// pair's price, a few orders at that price, and each token's price.
fn questions(pairs: &Value, prices: &HashMap<(String, String), Value>, sizes: &[f64]) -> Vec<Ask> {
    let mut asks = vec![
        Ask::plain("/v2/pairs".to_owned()),
        Ask::plain("/readyz".to_owned()),
    ];
    let Some(list) = pairs["pairs"].as_array() else {
        return asks;
    };
    let mut tokens = Vec::new();
    for pair in list {
        let (Some(x), Some(y)) = (pair["faucetIds"][0].as_str(), pair["faucetIds"][1].as_str())
        else {
            continue;
        };
        tokens.extend([x.to_owned(), y.to_owned()]);
        for (offered, requested) in [(x, y), (y, x)] {
            asks.push(Ask::plain(format!(
                "/v2/pair-price?offered_faucet={offered}&requested_faucet={requested}"
            )));
            let Some(price) = prices.get(&(offered.to_owned(), requested.to_owned())) else {
                continue;
            };
            let (Some(fill), Some(offered_decimals), Some(requested_decimals)) = (
                price["fillPrice"]
                    .as_str()
                    .and_then(|p| p.parse::<f64>().ok()),
                price["offeredDecimals"].as_u64(),
                price["requestedDecimals"].as_u64(),
            ) else {
                continue;
            };
            for size in sizes {
                let offered_amount = (size * 10f64.powi(offered_decimals as i32)).round() as u64;
                let requested_amount =
                    (size * fill * 10f64.powi(requested_decimals as i32)).floor() as u64;
                if offered_amount == 0 || requested_amount == 0 {
                    continue;
                }
                for version in ["v1", "v2"] {
                    asks.push(Ask {
                        key: format!("/{version}/swap-eta {offered}->{requested} size {size}"),
                        path: format!(
                            "/{version}/swap-eta?offered_faucet={offered}&offered_amount={offered_amount}\
                             &requested_faucet={requested}&requested_amount={requested_amount}&wait_ms=0"
                        ),
                    });
                }
            }
        }
    }
    tokens.sort();
    tokens.dedup();
    for token in &tokens {
        asks.push(Ask::plain(format!("/v1/price/{token}")));
    }
    asks.push(Ask::plain(format!("/v1/prices?ids={}", tokens.join(","))));
    asks
}

/// What one question's answers did this round.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Outcome {
    Same,
    /// One of the solver's answers of the last rounds: the quote host's lag.
    Lagging,
    Differs,
    /// Differs for the third round in a row.
    Persistent,
    /// The solver did not answer (restarting): nothing to compare.
    SolverUnreachable,
}

/// One question's history.
#[derive(Debug, Default)]
struct Question {
    /// The solver's answers of the last [`RECENT`] rounds, newest last.
    recent: VecDeque<Answer>,
    streak: u32,
    /// Whether each of the last [`WINDOW`] compared rounds differed.
    window: VecDeque<bool>,
    /// Seconds into the run it was first flapping.
    flapped_at: Option<u64>,
}

impl Question {
    fn observe(&mut self, old: &Answer, new: &Answer, tolerance_bps: f64, now: u64) -> Outcome {
        if old.status == 0 {
            return Outcome::SolverUnreachable;
        }
        let lagging = self
            .recent
            .iter()
            .any(|recent| same(recent, new, tolerance_bps));
        if self.recent.len() == RECENT {
            self.recent.pop_front();
        }
        self.recent.push_back(old.clone());
        let outcome = if same(old, new, tolerance_bps) {
            Outcome::Same
        } else if lagging {
            Outcome::Lagging
        } else {
            self.streak += 1;
            if self.streak >= 3 {
                Outcome::Persistent
            } else {
                Outcome::Differs
            }
        };
        if matches!(outcome, Outcome::Same | Outcome::Lagging) {
            self.streak = 0;
        }
        if self.window.len() == WINDOW {
            self.window.pop_front();
        }
        self.window
            .push_back(matches!(outcome, Outcome::Differs | Outcome::Persistent));
        if self.flapped_at.is_none() && self.flapping_now() {
            self.flapped_at = Some(now);
        }
        outcome
    }

    /// It differs too often in its last rounds, if never three in a row.
    fn flapping_now(&self) -> bool {
        let differed = self.window.iter().filter(|&&differed| differed).count();
        self.window.len() >= 20 && differed * 10 > self.window.len()
    }
}

#[derive(Debug, Default)]
struct Route {
    compared: u64,
    /// The solver answered 200.
    answered: u64,
}

#[derive(Debug, Default)]
struct Counts {
    rounds: u64,
    compared: u64,
    same: u64,
    lagging: u64,
    transient: u64,
    persistent: u64,
    solver_unreachable: u64,
    /// The solver answered, the quote host did not (counted in transient or
    /// persistent too).
    host_unreachable: u64,
    /// Questions not kept: over [`MAX_QUESTIONS`].
    dropped: u64,
    routes: BTreeMap<String, Route>,
}

/// The routes a passing run must have answers on.
const ROUTES: [&str; 7] = [
    "/v2/pairs",
    "/readyz",
    "/v2/pair-price",
    "/v1/swap-eta",
    "/v2/swap-eta",
    "/v1/price",
    "/v1/prices",
];

impl Counts {
    fn record(&mut self, route: &str, old: &Answer, outcome: Outcome) {
        self.compared += 1;
        let route = self.routes.entry(route.to_owned()).or_default();
        route.compared += 1;
        if old.status == 200 {
            route.answered += 1;
        }
        match outcome {
            Outcome::Same => self.same += 1,
            Outcome::Lagging => self.lagging += 1,
            Outcome::Differs => self.transient += 1,
            Outcome::Persistent => self.persistent += 1,
            Outcome::SolverUnreachable => self.solver_unreachable += 1,
        }
    }

    /// Why the run fails; empty if it passes.
    fn failures(&self, questions: &HashMap<String, Question>, min_answers: u64) -> Vec<String> {
        let mut failures = Vec::new();
        if self.persistent > 0 {
            failures.push(format!("{} persistent differences", self.persistent));
        }
        let flapped = questions
            .values()
            .filter(|question| question.flapped_at.is_some())
            .count();
        if flapped > 0 {
            failures.push(format!("{flapped} questions flapped"));
        }
        if self.host_unreachable > 0 {
            failures.push(format!(
                "the quote host did not answer {} times",
                self.host_unreachable
            ));
        }
        for route in ROUTES {
            let answered = self.routes.get(route).map_or(0, |route| route.answered);
            if answered < min_answers {
                failures.push(format!(
                    "{route}: {answered} answers with status 200, {min_answers} needed"
                ));
            }
        }
        failures
    }

    fn summary(
        &self,
        started: Instant,
        questions: &HashMap<String, Question>,
        min_answers: u64,
    ) -> Value {
        let mut flapping: Vec<(&String, u64)> = questions
            .iter()
            .filter_map(|(key, question)| Some((key, question.flapped_at?)))
            .collect();
        flapping.sort();
        let routes: BTreeMap<&String, Value> = self
            .routes
            .iter()
            .map(|(route, counts)| {
                (
                    route,
                    json!({"compared": counts.compared, "answered": counts.answered}),
                )
            })
            .collect();
        let failures = self.failures(questions, min_answers);
        json!({
            "summary": {
                "seconds": started.elapsed().as_secs(),
                "rounds": self.rounds,
                "compared": self.compared,
                "same": self.same,
                "lagging": self.lagging,
                "transient": self.transient,
                "persistent": self.persistent,
                "solver_unreachable": self.solver_unreachable,
                "host_unreachable": self.host_unreachable,
                "questions": questions.len(),
                "dropped": self.dropped,
                "routes": routes,
                "flapping": flapping
                    .iter()
                    .map(|(key, since)| json!({"question": key, "since_secs": since}))
                    .collect::<Vec<_>>(),
                "verdict": if failures.is_empty() { "pass" } else { "fail" },
                "failures": failures,
            }
        })
    }
}

fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_secs())
}

/// Ask both sides every question of `asks`, [`CONCURRENCY`] at a time.
async fn ask_both(
    client: &reqwest::Client,
    args: &Args,
    asks: Vec<Ask>,
) -> Vec<(Ask, Answer, Answer)> {
    let mut answers = Vec::with_capacity(asks.len());
    for chunk in asks.chunks(CONCURRENCY) {
        let mut set = tokio::task::JoinSet::new();
        for (index, ask_one) in chunk.iter().cloned().enumerate() {
            let (client, old, new) = (client.clone(), args.old.clone(), args.new.clone());
            set.spawn(async move {
                let (old, new) = tokio::join!(
                    ask(&client, &old, &ask_one.path),
                    ask(&client, &new, &ask_one.path)
                );
                (index, ask_one, old, new)
            });
        }
        let mut chunk_answers = Vec::with_capacity(chunk.len());
        // A task that panicked asks nothing this round.
        while let Some(done) = set.join_next().await {
            if let Ok(done) = done {
                chunk_answers.push(done);
            }
        }
        chunk_answers.sort_by_key(|(index, ..)| *index);
        answers.extend(
            chunk_answers
                .into_iter()
                .map(|(_, ask_one, old, new)| (ask_one, old, new)),
        );
    }
    answers
}

/// One round: the pairs list and prices from the solver, then every question.
async fn round(
    client: &reqwest::Client,
    args: &Args,
    started: Instant,
    counts: &mut Counts,
    history: &mut HashMap<String, Question>,
) {
    let pairs = ask(client, &args.old, "/v2/pairs").await.body;
    let mut prices = HashMap::new();
    if let Some(list) = pairs["pairs"].as_array() {
        for pair in list {
            let (Some(x), Some(y)) = (pair["faucetIds"][0].as_str(), pair["faucetIds"][1].as_str())
            else {
                continue;
            };
            for (offered, requested) in [(x, y), (y, x)] {
                let path =
                    format!("/v2/pair-price?offered_faucet={offered}&requested_faucet={requested}");
                let answer = ask(client, &args.old, &path).await;
                if answer.status == 200 {
                    prices.insert((offered.to_owned(), requested.to_owned()), answer.body);
                }
            }
        }
    }
    let now = started.elapsed().as_secs();
    for (asked, old, new) in ask_both(client, args, questions(&pairs, &prices, &args.sizes)).await {
        if !history.contains_key(&asked.key) && history.len() >= MAX_QUESTIONS {
            counts.dropped += 1;
            continue;
        }
        let question = history.entry(asked.key.clone()).or_default();
        let outcome = question.observe(&old, &new, args.tolerance_bps, now);
        if old.status != 0 && new.status == 0 {
            counts.host_unreachable += 1;
        }
        counts.record(asked.route(), &old, outcome);
        if outcome == Outcome::Persistent {
            println!(
                "{}",
                json!({
                    "difference": {
                        "question": asked.key,
                        "path": asked.path,
                        "at_secs": now,
                        "at_unix": unix_now(),
                        "old": {"status": old.status, "body": old.body},
                        "new": {"status": new.status, "body": new.body},
                    }
                })
            );
        }
    }
    counts.rounds += 1;
}

/// Ctrl-C or SIGTERM.
async fn stopped() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        match signal(SignalKind::terminate()) {
            Ok(mut term) => {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {}
                    _ = term.recv() => {}
                }
            }
            Err(_) => {
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args = match parse_args(std::env::args().skip(1)) {
        Ok(Some(args)) => args,
        Ok(None) => {
            println!("{USAGE}");
            return Ok(());
        }
        Err(error) => {
            eprintln!("{error}\n{USAGE}");
            std::process::exit(2);
        }
    };
    let client = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(2))
        .timeout(Duration::from_secs(10))
        .build()
        .context("HTTP client")?;
    let started = Instant::now();
    let mut counts = Counts::default();
    let mut history: HashMap<String, Question> = HashMap::new();
    let mut last_summary = Instant::now();
    let stop = stopped();
    tokio::pin!(stop);
    loop {
        let this_round = Instant::now();
        let finished = tokio::select! {
            () = round(&client, &args, started, &mut counts, &mut history) => false,
            () = &mut stop => true,
        };
        let out_of_time = args
            .duration
            .is_some_and(|duration| started.elapsed() >= duration);
        if finished || out_of_time {
            println!("{}", counts.summary(started, &history, args.min_answers));
            if !counts.failures(&history, args.min_answers).is_empty() {
                std::process::exit(1);
            }
            return Ok(());
        }
        if last_summary.elapsed() >= Duration::from_secs(60) {
            println!("{}", counts.summary(started, &history, args.min_answers));
            last_summary = Instant::now();
        }
        tokio::select! {
            () = tokio::time::sleep(args.interval.saturating_sub(this_round.elapsed())) => {}
            () = &mut stop => {
                println!("{}", counts.summary(started, &history, args.min_answers));
                if !counts.failures(&history, args.min_answers).is_empty() {
                    std::process::exit(1);
                }
                return Ok(());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn answer(status: u16, body: Value) -> Answer {
        Answer { status, body }
    }

    fn observe(question: &mut Question, old: &Answer, new: &Answer) -> Outcome {
        question.observe(old, new, 50.0, 0)
    }

    #[test]
    fn lag_is_not_a_difference_and_three_differences_in_a_row_are_persistent() {
        let answer = |x: u64| answer(200, json!({ "x": x }));
        let mut question = Question::default();
        assert_eq!(
            observe(&mut question, &answer(1), &answer(1)),
            Outcome::Same
        );
        // The host still says what the solver said one or two rounds ago.
        assert_eq!(
            observe(&mut question, &answer(2), &answer(1)),
            Outcome::Lagging
        );
        assert_eq!(
            observe(&mut question, &answer(3), &answer(1)),
            Outcome::Lagging
        );
        // A wrong answer while the solver's moves each round: still caught.
        assert_eq!(
            observe(&mut question, &answer(4), &answer(9)),
            Outcome::Differs
        );
        assert_eq!(
            observe(&mut question, &answer(5), &answer(9)),
            Outcome::Differs
        );
        assert_eq!(
            observe(&mut question, &answer(6), &answer(9)),
            Outcome::Persistent
        );
        assert_eq!(
            observe(&mut question, &answer(7), &answer(7)),
            Outcome::Same
        );
    }

    #[test]
    fn prices_within_the_tolerance_are_the_same_answer() {
        let price = |p: &str| answer(200, json!({"expectedPrice": p, "feePpm": 1000}));
        let mut question = Question::default();
        // 2.0000 against 2.0080: 40 bps.
        assert_eq!(
            observe(&mut question, &price("2.0000"), &price("2.0080")),
            Outcome::Same
        );
        // 2.0000 against 2.0200: 99 bps.
        assert_eq!(
            observe(&mut question, &price("2.0000"), &price("2.0200")),
            Outcome::Differs
        );
        // Other fields are not numbers with a tolerance unless they are numbers.
        assert!(!close(&json!({"a": "x"}), &json!({"a": "y"}), 50.0));
        assert!(!close(&json!({"a": 1}), &json!({"a": 1, "b": 2}), 50.0));
    }

    #[test]
    fn flapping_is_over_the_last_rounds_and_stays_listed() {
        let (ok, not_ready) = (
            answer(200, json!({"x": 1})),
            answer(503, json!({"error": "not_ready"})),
        );
        let mut question = Question::default();
        // A long clean run first: a ratio since the start would hide what comes.
        for _ in 0..1_000 {
            question.observe(&ok, &ok, 50.0, 1);
        }
        // Every other round for 30 rounds: 15 of the last 100 differ.
        for round in 0..30 {
            let new = if round % 2 == 0 { &ok } else { &not_ready };
            assert_ne!(question.observe(&ok, new, 50.0, 7), Outcome::Persistent);
        }
        assert_eq!(question.flapped_at, Some(7));
        // Clean again: no longer flapping now, still listed.
        for _ in 0..WINDOW {
            question.observe(&ok, &ok, 50.0, 9);
        }
        assert!(!question.flapping_now());
        assert_eq!(question.flapped_at, Some(7));
    }

    #[test]
    fn a_swap_eta_question_keeps_its_history_while_its_amounts_move() {
        let pairs = json!({"pairs": [{"name": "A-B", "faucetIds": ["0xa", "0xb"]}]});
        let price = |fill: &str| {
            let mut prices = HashMap::new();
            prices.insert(
                ("0xa".to_owned(), "0xb".to_owned()),
                json!({"fillPrice": fill, "offeredDecimals": 0, "requestedDecimals": 0}),
            );
            prices
        };
        let first = questions(&pairs, &price("2.5"), &[10.0]);
        let second = questions(&pairs, &price("2.7"), &[10.0]);
        let swap = |asks: &[Ask]| {
            asks.iter()
                .find(|ask| ask.path.starts_with("/v2/swap-eta"))
                .cloned()
                .unwrap()
        };
        assert_ne!(swap(&first).path, swap(&second).path);
        assert_eq!(swap(&first).key, swap(&second).key);
        assert_eq!(swap(&first).route(), "/v2/swap-eta");
    }

    #[test]
    fn a_run_that_compared_nothing_or_could_not_reach_the_host_fails() {
        let mut counts = Counts::default();
        let history = HashMap::new();
        // Nothing answered: every route is short.
        assert_eq!(counts.failures(&history, 1).len(), ROUTES.len());
        let ok = answer(200, json!({}));
        for route in ROUTES {
            counts.record(route, &ok, Outcome::Same);
        }
        assert!(counts.failures(&history, 1).is_empty());
        counts.host_unreachable = 1;
        assert_eq!(counts.failures(&history, 1).len(), 1);
        // The solver not answering is not compared.
        let mut question = Question::default();
        let none = answer(0, json!("connection refused"));
        assert_eq!(
            observe(&mut question, &none, &ok),
            Outcome::SolverUnreachable
        );
    }

    #[test]
    fn usage_errors_and_help() {
        let parse = |line: &str| parse_args(line.split_whitespace().map(str::to_owned));
        assert!(parse("--help").unwrap().is_none());
        assert!(parse("--old 127.0.0.1:1 --new http://b").is_err());
        assert!(parse("--old http://a").is_err());
        let args = parse("--old http://a/ --new http://b --tolerance-bps 10 --min-answers 5")
            .unwrap()
            .unwrap();
        assert_eq!(
            (args.old.as_str(), args.tolerance_bps, args.min_answers),
            ("http://a", 10.0, 5)
        );
    }

    #[test]
    fn the_time_an_answer_was_built_is_not_compared() {
        let value = json!({"asOf": 5, "price": "2", "nested": [{"as_of": 1, "y": 0}]});
        assert_eq!(
            without_time(value),
            json!({"price": "2", "nested": [{"y": 0}]})
        );
    }

    #[test]
    fn questions_cover_every_pair_both_ways_and_every_token() {
        let pairs = json!({"pairs": [{"name": "A-B", "faucetIds": ["0xa", "0xb"]}]});
        let mut prices = HashMap::new();
        prices.insert(
            ("0xa".to_owned(), "0xb".to_owned()),
            json!({"fillPrice": "2.5", "offeredDecimals": 6, "requestedDecimals": 0}),
        );
        let paths: Vec<String> = questions(&pairs, &prices, &[1.0, 10.0])
            .into_iter()
            .map(|ask| ask.path)
            .collect();
        for expected in [
            "/v2/pairs",
            "/readyz",
            "/v2/pair-price?offered_faucet=0xa&requested_faucet=0xb",
            "/v2/pair-price?offered_faucet=0xb&requested_faucet=0xa",
            "/v2/swap-eta?offered_faucet=0xa&offered_amount=1000000&requested_faucet=0xb&requested_amount=2&wait_ms=0",
            "/v1/swap-eta?offered_faucet=0xa&offered_amount=10000000&requested_faucet=0xb&requested_amount=25&wait_ms=0",
            "/v1/price/0xa",
            "/v1/price/0xb",
            "/v1/prices?ids=0xa,0xb",
        ] {
            assert!(paths.iter().any(|path| path == expected), "{expected}: {paths:#?}");
        }
        // No price for b -> a: only its pair-price question.
        assert!(!paths
            .iter()
            .any(|path| path.contains("swap-eta?offered_faucet=0xb")));
    }
}

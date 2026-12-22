//! Deliberately local REST transport. No credentials, DNS, proxies or redirects.
use super::Balance;
use calcugator::Error;
use reqwest::{Client, Method};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use std::{collections::BTreeMap, time::Duration};

#[cfg(test)]
#[derive(Default, Debug, Clone, Copy)]
pub(crate) struct Counts {
    pub reads: usize,
    pub clocks: usize,
    pub balances: usize,
    pub receipts: usize,
    pub time_only: usize,
}

struct PayerRow {
    observed: u64,
    balance: Option<Balance>,
}

#[derive(Debug)]
pub(crate) enum Fault {
    Aborted,
    Failed(Error),
}

impl From<Error> for Fault {
    fn from(e: Error) -> Self {
        Self::Failed(e)
    }
}

impl From<serde_json::Error> for Fault {
    fn from(_: serde_json::Error) -> Self {
        Self::Failed(Error::Backend)
    }
}

pub(crate) type Result<T> = std::result::Result<T, Fault>;

pub(crate) struct Emulator {
    client: Client,
    url: String,
    pub step: u64,
    #[cfg(test)]
    pub wall: Option<u64>,
    #[cfg(test)]
    pub counts: std::sync::Mutex<Counts>,
}

pub(crate) struct Transaction<'a> {
    emulator: &'a Emulator,
    session: String,
    id: String,
    pub domain: &'a str,
    pub now: u64,
    floor: u64,
    payers: BTreeMap<String, PayerRow>,
    pub mutations: Vec<Value>,
}

type Work<'a, T> = std::pin::Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>;

impl Emulator {
    pub fn new(port: u16) -> Self {
        Self {
            step: 1,
            #[cfg(test)]
            wall: None,
            #[cfg(test)]
            counts: Default::default(),
            url: format!("http://127.0.0.1:{port}/v1/"),
            client: Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap(),
        }
    }

    async fn call(&self, path: &str, body: Option<Value>) -> Result<Value> {
        let method = if body.is_some() {
            Method::POST
        } else {
            Method::DELETE
        };
        let req = self.client.request(method, format!("{}{path}", self.url));
        let req = if let Some(value) = body {
            req.json(&value)
        } else {
            req
        };
        let response = req.send().await.map_err(|_| Error::Unavailable)?;
        let status = response.status();
        let data: Value = response.json().await.map_err(|_| Error::Unavailable)?;
        if status.is_success() {
            return Ok(data);
        }
        // The emulator can return bare numeric gRPC codes over REST.
        match (data["code"].as_u64(), data["error"]["status"].as_str()) {
            (Some(10), _) | (_, Some("ABORTED")) => Err(Fault::Aborted),
            (Some(4 | 14), _) | (_, Some("UNAVAILABLE" | "DEADLINE_EXCEEDED")) => {
                Err(Error::Unavailable.into())
            }
            _ => Err(Error::Backend.into()),
        }
    }

    pub async fn run<'env, T>(
        &'env self,
        domain: &'env str,
        f: impl for<'a> Fn(&'a mut Transaction<'env>) -> Work<'a, T>,
    ) -> std::result::Result<T, Error> {
        let path = "projects/local-quota/instances/emulator/databases/quota/sessions";
        let session = self
            .call(path, Some(json!({})))
            .await
            .map_err(Fault::error)?;
        let name = session["name"].as_str().ok_or(Error::Backend)?;
        let mut result = Err(Error::Unavailable);
        for attempt in 0..8 {
            match self.attempt(domain, name, &f).await {
                Err(Fault::Aborted) => {
                    tokio::time::sleep(Duration::from_millis(1 << attempt)).await
                }
                other => {
                    result = other.map_err(Fault::error);
                    break;
                }
            }
        }
        // A failed session deletion cannot invalidate a confirmed commit.
        let _ = self.call(name, None).await;
        result
    }

    async fn attempt<'env, T>(
        &'env self,
        domain: &'env str,
        session: &str,
        f: &impl for<'a> Fn(&'a mut Transaction<'env>) -> Work<'a, T>,
    ) -> Result<T> {
        let begin = self
            .call(
                &format!("{session}:beginTransaction"),
                Some(json!({"options":{"readWrite":{}}})),
            )
            .await?;
        let mut tx = Transaction {
            emulator: self,
            session: session.to_owned(),
            domain,
            id: begin["id"].as_str().ok_or(Error::Backend)?.into(),
            now: 0,
            floor: 0,
            payers: BTreeMap::new(),
            mutations: vec![],
        };
        let value = async {
            let sql = "SELECT UNIX_MILLIS(CURRENT_TIMESTAMP()),
                       IFNULL((SELECT Observed FROM Clocks WHERE DomainId=@domain),0),
                       IFNULL((SELECT StepMs FROM Clocks WHERE DomainId=@domain),0)";
            let rows = tx.query(sql).await?;
            let row = rows.first().ok_or(Error::Backend)?;
            // The serializable transaction retains this read even when the
            // operation has no clock mutation. Re-sample on every abort.
            let floor = number(&row[1])?;
            let step = number(&row[2])?;
            if step != 0 && step != self.step {
                return Err(Error::Backend.into());
            }
            tx.floor = floor;
            let wall = number(&row[0])?;
            #[cfg(test)]
            let wall = self.wall.unwrap_or(wall);
            tx.now = wall.max(floor);
            let answer = f(&mut tx).await?;
            Ok((answer, step == 0))
        }
        .await;
        match value {
            Ok((answer, initialize)) => {
                tx.flush_times();
                if let Some(write) =
                    clock_advance(domain, tx.floor, tx.checkpoint(), self.step, initialize)
                {
                    tx.mutations.push(write);
                }
                self.call(
                    &format!("{session}:commit"),
                    Some(json!({"transactionId":tx.id,"mutations":tx.mutations})),
                )
                .await?;
                #[cfg(test)]
                {
                    let mut counts = self.counts.lock().unwrap();
                    for mutation in &tx.mutations {
                        let upsert = &mutation["insertOrUpdate"];
                        match upsert["table"].as_str() {
                            Some("Clocks") => counts.clocks += 1,
                            Some("Balances") => {
                                counts.balances += 1;
                                if !upsert["columns"]
                                    .as_array()
                                    .unwrap()
                                    .iter()
                                    .any(|c| c == "Payload")
                                {
                                    counts.time_only += 1;
                                }
                            }
                            Some("Receipts") => counts.receipts += 1,
                            _ if mutation["delete"]["table"] == "Receipts" => counts.receipts += 1,
                            _ => panic!("unexpected mutation"),
                        }
                    }
                }
                Ok(answer)
            }
            Err(error) => {
                let _ = self
                    .call(
                        &format!("{session}:rollback"),
                        Some(json!({"transactionId":tx.id})),
                    )
                    .await;
                Err(error)
            }
        }
    }
}

impl Fault {
    fn error(self) -> Error {
        match self {
            Self::Aborted => Error::Unavailable,
            Self::Failed(e) => e,
        }
    }
}

fn number(v: &Value) -> Result<u64> {
    v.as_str()
        .and_then(|s| s.parse().ok())
        .ok_or(Error::Backend.into())
}

impl Transaction<'_> {
    pub fn checkpoint(&self) -> u64 {
        self.now - self.now % self.emulator.step
    }

    pub fn upper(&self) -> u64 {
        self.now.max(self.floor + (self.emulator.step - 1))
    }

    pub fn cleanup_at(&self, cutoff: u64) -> u64 {
        cutoff.div_ceil(self.emulator.step) * self.emulator.step
    }

    // Only the experiment needs exact local times. Read every participant
    // before publishing their common maximum, including on reports and denials.
    pub async fn observe<'a>(&mut self, names: impl Iterator<Item = &'a str>) -> Result<()> {
        if self.emulator.step == 1 {
            return Ok(());
        }
        for name in names {
            if self.payers.contains_key(name) {
                continue;
            }
            let rows = self
                .rows(
                    "read",
                    json!({
                        "table": "Balances",
                        "columns": ["Observed", "Payload"],
                        "keySet": {"keys": [[self.domain, name]]}
                    }),
                )
                .await?;
            // A report may leave only a timestamp. An aligned admission may
            // leave only a balance. Neither case needs a second read.
            let (time, payload): (Option<String>, Option<String>) = match rows.into_iter().next() {
                Some(row) => serde_json::from_value(row)?,
                None => (None, None),
            };
            let observed = time
                .map(|v| v.parse().map_err(|_| Error::Backend))
                .transpose()?
                .unwrap_or(0);
            let balance = payload.as_deref().map(serde_json::from_str).transpose()?;
            self.now = self.now.max(observed);
            self.payers
                .insert(name.to_owned(), PayerRow { observed, balance });
        }
        Ok(())
    }

    pub async fn balance(&self, name: &str) -> Result<Option<Balance>> {
        if self.emulator.step == 1 {
            return self.read("Balances", name).await;
        }
        Ok(self.payers.get(name).ok_or(Error::Internal)?.balance)
    }

    pub fn save_balance(&mut self, name: String, balance: Balance) -> Result<()> {
        let payload = serde_json::to_string(&balance)?;
        let mut columns = vec!["DomainId", "Payer", "Payload"];
        let mut values = vec![self.domain, &name, &payload];
        let time;
        if self.emulator.step != 1 {
            let row = self.payers.remove(&name).ok_or(Error::Internal)?;
            if self.needs_time(&row) {
                time = self.now.to_string();
                columns.push("Observed");
                values.push(&time);
            }
        }
        self.mutations.push(json!({"insertOrUpdate": {
            "table": "Balances", "columns": columns, "values": [values]
        }}));
        Ok(())
    }

    fn needs_time(&self, row: &PayerRow) -> bool {
        row.observed < self.now && self.now > self.checkpoint()
    }

    // Only rows without an accounting mutation remain. Omit Payload so
    // reports, denials and replays never overwrite an existing balance.
    fn flush_times(&mut self) {
        for (name, row) in &self.payers {
            if self.needs_time(row) {
                self.mutations.push(json!({"insertOrUpdate": {
                    "table": "Balances",
                    "columns": ["DomainId", "Payer", "Observed"],
                    "values": [[self.domain, name, self.now.to_string()]]
                }}));
            }
        }
    }

    pub async fn query(&self, sql: &str) -> Result<Vec<Value>> {
        self.rows(
            "executeSql",
            json!({"sql":sql,"params":{"domain":self.domain},
            "paramTypes":{"domain":{"code":"STRING"}}}),
        )
        .await
    }

    pub async fn read<T: DeserializeOwned>(&self, table: &str, key: &str) -> Result<Option<T>> {
        let rows = self
            .rows(
                "read",
                json!({"table":table,"columns":["Payload"],
            "keySet":{"keys":[[self.domain,key]]}}),
            )
            .await?;
        rows.first()
            .map(|row| {
                Ok(serde_json::from_str(
                    row[0].as_str().ok_or(Error::Backend)?,
                )?)
            })
            .transpose()
    }

    async fn rows(&self, op: &str, mut body: Value) -> Result<Vec<Value>> {
        body["transaction"] = json!({"id":self.id});
        let data = self
            .emulator
            .call(&format!("{}:{op}", self.session), Some(body))
            .await?;
        #[cfg(test)]
        {
            self.emulator.counts.lock().unwrap().reads += 1;
        }
        match data.get("rows") {
            None => Ok(Vec::new()),
            Some(rows) => Ok(serde_json::from_value(rows.clone())?),
        }
    }
}

fn clock_advance(domain: &str, floor: u64, now: u64, step: u64, initialize: bool) -> Option<Value> {
    (initialize || now > floor).then(|| {
        json!({
            "insertOrUpdate": {
                "table": "Clocks",
                "columns": ["DomainId", "Observed", "StepMs"],
                "values": [[domain, now.to_string(), step.to_string()]]
            }
        })
    })
}

#[test]
fn only_advances_mutate_the_clock() {
    let mut floor = 0_u64;
    let mut writes = Vec::new();
    for wall in [10, 10, 8, 11, 11, 9] {
        let now = floor.max(wall);
        if let Some(write) = clock_advance("test", floor, now, 1, false) {
            writes.push(write["insertOrUpdate"]["values"][0].clone());
            floor = now;
        }
    }
    assert_eq!(
        writes,
        [json!(["test", "10", "1"]), json!(["test", "11", "1"])]
    );
}

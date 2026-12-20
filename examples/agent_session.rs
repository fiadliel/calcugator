//! Meter tool calls for one session and its subagent. See the crate README.
use calcugator::{
    Bucket, Charge, Error, MemoryClient, Policy, QuotaAdmin, QuotaClient, Reservation,
};
use std::{collections::BTreeMap, time::Duration};

// The scheduler creates this once and reuses it on every retry. Each
// example run has its own store or namespace, so the ID is unique there.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct SessionKey {
    id: u64,
    create_before_ms: u64,
}

impl SessionKey {
    fn new(now_ms: u64) -> Self {
        Self {
            id: 42,
            create_before_ms: now_ms + 10_000,
        }
    }

    fn grants(self) -> [Payer; 2] {
        [Session(self), Agent(self, 1)]
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Payer {
    Company,
    Tenant(u64),
    Session(SessionKey),
    Agent(SessionKey, u64),
    Provider,
}
use Payer::{Agent, Company, Provider, Session, Tenant};

impl Bucket for Payer {
    fn policy(&self) -> Policy {
        match self {
            Company => Policy::Allowance { capacity: 100 },
            Tenant(_) => Policy::Allowance { capacity: 50 },
            Session(key) => Policy::Grant {
                capacity: 12,
                create_before_ms: key.create_before_ms,
            },
            Agent(key, _) => Policy::Grant {
                capacity: 5,
                create_before_ms: key.create_before_ms,
            },
            Provider => Policy::Concurrent { capacity: 3 },
        }
    }
}

fn charge(key: &Payer) -> Charge {
    match key {
        Provider => Charge::Fixed,
        _ => Charge::Meter(0),
    }
}

type Hold = Reservation<Payer, 1>;
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

fn payers(key: SessionKey, child: bool, cap: u64) -> BTreeMap<Payer, u64> {
    let mut amounts = BTreeMap::from([
        (Company, cap),
        (Tenant(7), cap),
        (Session(key), cap),
        (Provider, 1),
    ]);
    if child {
        amounts.insert(Agent(key, 1), cap);
    }
    amounts
}

async fn tool((hold, cap): (Hold, u64), requested: u64) -> std::result::Result<u64, Error> {
    let call = hold.dispatch([cap])?;
    // The simulated provider enforces the cap and reports actual usage.
    tokio::task::yield_now().await;
    let used = requested.min(cap);
    call.finish([used])?;
    Ok(used)
}

async fn run_tools(client: &impl QuotaClient<Payer>, key: SessionKey) -> Result<()> {
    let admit = async |child, cap| {
        client
            .reserve(payers(key, child, cap), [cap])
            .await
            .map(|hold| (hold, cap))
    };
    // Admit both calls before either can finish. Each has its own lease.
    let (parent, child) = tokio::try_join!(admit(false, 5), admit(true, 4))?;
    let Err(denial) = admit(false, 4).await else {
        return Err("overbooked the session".into());
    };
    assert_eq!(denial.payer(), Some(&Session(key)));
    assert_eq!(
        denial.recovery(),
        Some(calcugator::Recovery::WaitForCapacity)
    );
    println!("9 of 12 credits reserved. A third call requesting 4 must wait.");

    let (first, second) = tokio::try_join!(tool(parent, 3), tool(child, 2))?;
    println!("Parent spent {first} credits and subagent spent {second}.");

    // Even if Redis still holds both maxima, the next 2 credits fit.
    let (hold, cap) = admit(false, 2).await?;
    let stalled = async move {
        let call = hold.dispatch([cap])?;
        let usage = std::future::pending::<u64>().await;
        call.finish([usage])
    };
    if let Ok(result) = tokio::time::timeout(Duration::from_millis(5), stalled).await {
        result?;
        return Err("expected the simulated provider to time out".into());
    }
    println!("Cancelled after dispatch. Unknown usage costs the full 2 credits.");

    Ok(())
}

// Only the scheduler has administrative access. Attempt both closures even
// if creation returned an ambiguous error or the tool call failed.
async fn session(
    client: &(impl QuotaClient<Payer> + QuotaAdmin<Payer>),
    key: SessionKey,
) -> Result<()> {
    let result = async {
        for grant in key.grants() {
            client.create_grant(grant).await?;
        }
        run_tools(client, key).await
    }
    .await;
    let [parent, child] = key.grants();
    let (parent_closed, child_closed) = tokio::join!(
        client.close_allowance(parent),
        client.close_allowance(child)
    );
    parent_closed?;
    child_closed?;
    result?;

    let Err(denial) = client.reserve(payers(key, false, 1), [1]).await else {
        return Err("closed session admitted work".into());
    };
    assert_eq!(denial.payer(), Some(&parent));
    assert_eq!(
        denial.recovery(),
        Some(calcugator::Recovery::AllowanceClosed)
    );
    for grant in key.grants() {
        assert_eq!(
            client.create_grant(grant).await,
            Err(Error::AllowanceClosed)
        );
    }
    println!("Session closed. New work and delayed creation retries are denied.");
    Ok(())
}

async fn check_cleanup(admin: &impl QuotaAdmin<Payer>, key: SessionKey) -> Result<()> {
    for grant in key.grants() {
        assert!(admin.retire_allowance(&grant).await?);
        // Replay the original creation after even the closure marker is gone.
        assert_eq!(admin.create_grant(grant).await, Err(Error::AllowanceClosed));
    }
    println!("Both grants retired. Replaying creation still fails.");
    Ok(())
}

async fn memory() -> Result<()> {
    let client = MemoryClient::manual(charge);
    let key = SessionKey::new(0);
    session(&client, key).await?;
    assert_eq!(client.usage(&Company)?.available(), 93);
    assert_eq!(client.usage(&Tenant(7))?.available(), 43);
    assert_eq!(client.usage(&Provider)?.available(), 3);
    println!("7 credits charged. All provider slots free.");
    assert!(!client.retire_allowance(&Session(key))?);
    client.advance(Duration::from_millis(key.create_before_ms))?;
    check_cleanup(&client, key).await
}

#[cfg(feature = "redis")]
impl calcugator::redis::RedisKey for Payer {
    fn redis_key(&self) -> String {
        match self {
            Company => "company".into(),
            Tenant(id) => format!("tenant:{id}"),
            Session(key) => format!("session:{}:{}", key.id, key.create_before_ms),
            Agent(key, id) => format!("agent:{}:{}:{id}", key.id, key.create_before_ms),
            Provider => "provider".into(),
        }
    }
}

#[cfg(feature = "redis")]
async fn redis() -> Result<()> {
    use calcugator::redis::{RedisClient, RedisConfig, RedisStore};
    use std::{num::NonZeroUsize, sync::Arc};
    let url = std::env::var("CALCUGATOR_TEST_REDIS_URL")?;
    let namespace = format!("example_{}", rand::random::<u128>());
    let store = Arc::new(RedisStore::new(RedisConfig {
        url: &url,
        namespace: &namespace,
    })?);
    let client = RedisClient::new(store.clone(), Duration::from_secs(5), charge)?;
    let key = SessionKey::new(store.issue(rand::random()).await?.issued_ms);
    let result = session(&client, key).await;
    client.shutdown().await;
    result?;
    assert_eq!(store.usage(&Company).await?.available(), 93);
    assert_eq!(store.usage(&Tenant(7)).await?.available(), 43);
    assert_eq!(store.usage(&Provider).await?.available(), 3);
    println!("7 credits charged. All provider slots free.");
    // Shutdown drains settlement tasks. Receipts outlive those tasks. A
    // service would run this sweep periodically, independently of workers.
    println!("Waiting for the Redis replay window to close (60 seconds).");
    tokio::time::sleep(calcugator::leases::REPLAY_WINDOW).await;
    let batch = NonZeroUsize::new(64).unwrap();
    while store.sweep(batch).await? == batch.get() {}
    check_cleanup(store.as_ref(), key).await
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    match std::env::args().nth(1).as_deref() {
        None => memory().await,
        #[cfg(feature = "redis")]
        Some("--redis") => redis().await,
        _ => Err("use no arguments for memory or enable the redis feature and pass --redis".into()),
    }
}

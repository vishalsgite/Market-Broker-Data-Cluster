//! Timestamp-aware shadow producer. A physical send has its own creation time.
//! Receipt, market clocks and durable identity remain in the immutable IPC payload.
use rskafka::client::{
    partition::{Compression, PartitionClient, UnknownTopicHandling},
    Client, ClientBuilder,
};
use rskafka::record::Record;
use std::{collections::BTreeMap, hash::Hasher, time::Duration};
use tokio::runtime::{Builder, Runtime};

pub(crate) struct ShadowProducer {
    client: Client,
    partitions: BTreeMap<i32, PartitionClient>,
    count: Option<u32>,
    deadline: Duration,
    runtime: Runtime,
}

fn record(key: &str, bytes: &[u8]) -> Record {
    Record {
        key: Some(key.as_bytes().to_vec()),
        value: Some(bytes.to_vec()),
        headers: Default::default(),
        timestamp: chrono::Utc::now(),
    }
}

impl ShadowProducer {
    pub fn connect(hosts: &str, timeout: u64) -> Option<Self> {
        let deadline = Duration::from_millis(timeout);
        let runtime = Builder::new_current_thread().enable_all().build().ok()?;
        let client = runtime.block_on(async {
            let builder = ClientBuilder::new(hosts.split(',').map(str::to_owned).collect());
            tokio::time::timeout(deadline, builder.build())
                .await
                .ok()?
                .ok()
        })?;
        Some(Self {
            client,
            partitions: BTreeMap::new(),
            count: None,
            deadline,
            runtime,
        })
    }

    // One route is bound to a single configured topic. Keep the former key hash
    // and order within each partition. The client requires all in-sync replicas.
    // Timeout or partial success leaves the entire group replayable.
    pub fn send(&mut self, topic: &str, data: &[(String, Vec<u8>)]) -> bool {
        let client = &self.client;
        let partitions = &mut self.partitions;
        let count = &mut self.count;
        let publish = async {
            let n = match *count {
                Some(n) => n,
                None => {
                    let metadata = client
                        .list_topics()
                        .await
                        .ok()?
                        .into_iter()
                        .find(|t| t.name == topic)?;
                    let n = u32::try_from(metadata.partitions.len()).ok()?;
                    if n == 0
                        || !metadata
                            .partitions
                            .iter()
                            .copied()
                            .eq(0..i32::try_from(n).ok()?)
                    {
                        return None;
                    }
                    *count = Some(n);
                    n
                }
            };
            let mut groups = BTreeMap::<i32, Vec<Record>>::new();
            for (key, value) in data {
                let mut hash = kafka::producer::DefaultHasher::default();
                hash.write(key.as_bytes());
                let id = (hash.finish() as u32 % n) as i32;
                groups.entry(id).or_default().push(record(key, value));
            }
            for (id, records) in groups {
                if let std::collections::btree_map::Entry::Vacant(slot) = partitions.entry(id) {
                    slot.insert(
                        client
                            .partition_client(topic, id, UnknownTopicHandling::Error)
                            .await
                            .ok()?,
                    );
                }
                let expected = records.len();
                let offsets = partitions[&id]
                    .produce(records, Compression::NoCompression)
                    .await
                    .ok()?;
                if offsets.len() != expected || offsets.iter().any(|v| *v < 0) {
                    return None;
                }
            }
            Some(())
        };
        self.runtime.block_on(async {
            matches!(
                tokio::time::timeout(self.deadline, publish).await,
                Ok(Some(()))
            )
        })
    }
}

#[test]
fn creation_time_belongs_to_the_send_and_preserves_payload() {
    let start = chrono::Utc::now();
    let sent = record("scope", b"original:receipt");
    assert!(sent.timestamp >= start && sent.timestamp <= chrono::Utc::now());
    assert_eq!(sent.key.unwrap(), b"scope");
    assert_eq!(sent.value.unwrap(), b"original:receipt");
}

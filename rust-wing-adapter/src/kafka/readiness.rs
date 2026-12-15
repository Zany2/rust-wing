use std::collections::HashMap;

use serde::Deserialize;

// Read only the librdkafka statistics needed for idle-consumer readiness 仅读取空闲消费者就绪判断所需的 librdkafka 统计字段
#[derive(Deserialize)]
struct Sample {
    cgrp: Option<Group>,
    brokers: HashMap<String, Broker>,
    topics: HashMap<String, Topic>,
}

#[derive(Deserialize)]
struct Group {
    state: String,
    join_state: String,
    assignment_size: i32,
}

#[derive(Deserialize)]
struct Broker {
    nodeid: i32,
    state: String,
}

#[derive(Deserialize)]
struct Topic {
    partitions: HashMap<i32, Partition>,
}

#[derive(Deserialize)]
struct Partition {
    partition: i32,
    broker: i32,
    desired: bool,
    unknown: bool,
    fetch_state: String,
}

// No business message is needed to confirm assignment and its fetch connections 无需业务消息即可确认分区归属及其拉取连接
pub(super) fn is_ready(statistics: &[u8]) -> bool {
    let Ok(sample) = serde_json::from_slice::<Sample>(statistics) else {
        return false;
    };
    let Some(group) = sample.cgrp else {
        return false;
    };
    if group.state != "up" || group.join_state != "steady" || group.assignment_size <= 0 {
        return false;
    }
    let mut assigned = 0;
    for partition in sample
        .topics
        .values()
        .flat_map(|topic| topic.partitions.values())
        .filter(|partition| partition.partition >= 0 && partition.desired)
    {
        assigned += 1;
        if partition.unknown
            || partition.fetch_state != "active"
            || partition.broker < 0
            || !sample
                .brokers
                .values()
                .any(|broker| broker.nodeid == partition.broker && broker.state == "UP")
        {
            return false;
        }
    }
    assigned == group.assignment_size
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    fn idle_sample() -> Value {
        json!({
            "cgrp": {"state": "up", "join_state": "steady", "assignment_size": 1},
            "brokers": {"leader": {"nodeid": 1, "state": "UP"}, "unused": {"nodeid": 2, "state": "DOWN"}},
            "topics": {"node": {"partitions": {"0": {
                "partition": 0, "broker": 1, "desired": true, "unknown": false, "fetch_state": "active"
            }}}}
        })
    }

    // Empty payload history does not prevent readiness or recovery 没有历史消息不影响就绪或恢复
    #[test]
    fn idle_assignment_recovers_when_its_broker_returns() {
        let mut sample = idle_sample();
        assert!(super::is_ready(&serde_json::to_vec(&sample).unwrap()));
        sample["brokers"]["leader"]["state"] = json!("DOWN");
        assert!(!super::is_ready(&serde_json::to_vec(&sample).unwrap()));
        sample["brokers"]["leader"]["state"] = json!("UP");
        assert!(super::is_ready(&serde_json::to_vec(&sample).unwrap()));
    }

    // Incomplete or revoked assignments must keep admission closed 未完成或已撤销的分配必须保持接入关闭
    #[test]
    fn incomplete_assignment_is_not_ready() {
        for (field, value) in [
            ("assignment_size", json!(0)),
            ("assignment_size", json!(2)),
            ("join_state", json!("wait-join")),
            ("state", json!("query-coord")),
        ] {
            let mut sample = idle_sample();
            sample["cgrp"][field] = value;
            assert!(!super::is_ready(&serde_json::to_vec(&sample).unwrap()));
        }
        for (field, value) in [
            ("desired", json!(false)),
            ("unknown", json!(true)),
            ("fetch_state", json!("stopped")),
            ("broker", json!(-1)),
        ] {
            let mut sample = idle_sample();
            sample["topics"]["node"]["partitions"]["0"][field] = value;
            assert!(!super::is_ready(&serde_json::to_vec(&sample).unwrap()));
        }
        assert!(!super::is_ready(b"{}"));
        assert!(!super::is_ready(b"invalid"));
    }
}

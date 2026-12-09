//! Synchronous durable stepping for the split Rafter runtime.
use crate::storage::Node;
use anyhow::{bail, Result};
use rafter::{Input, NodeId, Output, Role, Term};

pub struct Driver(Box<Node>);

impl Driver {
    pub fn new(node: Node, pipelined: bool, _: bool, _: usize) -> Result<Self> {
        if pipelined {
            bail!("the split Rafter stack uses synchronous durable stepping");
        }
        Ok(Self(Box::new(node)))
    }

    pub fn ready(&self) -> &Node {
        &self.0
    }

    pub fn ready_mut(&mut self) -> &mut Node {
        &mut self.0
    }

    pub fn current_term(&self) -> Term {
        self.0.current_term()
    }

    pub fn role(&self) -> Role {
        self.0.role()
    }

    pub fn leader_hint(&self) -> Option<NodeId> {
        self.0.leader_hint()
    }

    pub fn step_batch(&mut self, inputs: Vec<Input>) -> Result<Vec<Output>> {
        Ok(self.0.step_batch(inputs)?)
    }

    pub fn pending(&self) -> bool {
        false
    }

    pub fn complete(&mut self) -> Result<Option<Vec<Output>>> {
        Ok(None)
    }

    pub fn stats(&self) -> serde_json::Value {
        serde_json::json!({"enabled": false})
    }

    #[cfg(feature = "peer-group-commit")]
    pub fn native_counters(&self) -> Vec<(&'static str, rafter_storage::telemetry::Metric)> {
        rafter_storage::telemetry::snapshot()
    }
}

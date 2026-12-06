//! The event channels of the graph, one row per topic hub, for the service map of
//! `graph --format html|mermaid` (9.0 ticket T18).
//!
//! A channel is a hub of the topic pass (`kafka:orders`, `orders`) with the producer and consumer
//! sites linked to it. Nothing is derived here: the hubs and `Produces` / `Consumes` edges are
//! the ones `trace_flow` and `event_anomalies` already read, so the map and the chains agree.
//! Every list is sorted by `(path, line, name, id)`, hubs by `(key, broker, id)`.

use super::flow::{node_key, weakest};
use super::*;

/// A producer or consumer site on a channel.
#[derive(Debug, Clone, Copy)]
pub struct ChannelSite<'g> {
    pub node: &'g ContractNode,
    /// How the site is linked to the hub (`heuristic` for a decorator or pattern match).
    pub confidence: EdgeConfidence,
}

/// One topic hub with its sites.
#[derive(Debug, Clone)]
pub struct Channel<'g> {
    pub hub: &'g ContractNode,
    /// The topic key without a broker qualifier.
    pub key: &'g str,
    /// The hub's broker, else the name's only known broker; `None` when it is not known.
    pub broker: Option<Broker>,
    pub producers: Vec<ChannelSite<'g>>,
    pub consumers: Vec<ChannelSite<'g>>,
    /// Sites left out by the caller's `hide` rule (test files).
    pub hidden: usize,
}

impl Channel<'_> {
    /// The hub's name as the chain engine writes it in its steps (`kafka:orders`, `orders`).
    pub fn label(&self) -> &str {
        self.hub.name.as_str()
    }

    /// The `trace_flow` target of this channel: the qualified name for a broker hub, else the
    /// bare key.
    pub fn target(&self) -> &str {
        if ContractGraph::hub_broker(self.hub).is_some() {
            self.hub.name.as_str()
        } else {
            self.key
        }
    }

    /// Weakest link among the sites, `heuristic` when the broker is not known: an extractor that
    /// does not identify the transport never gives an `exact` channel.
    pub fn confidence(&self) -> EdgeConfidence {
        let base = if self.broker.is_some() {
            EdgeConfidence::Exact
        } else {
            EdgeConfidence::Heuristic
        };
        self.producers
            .iter()
            .chain(&self.consumers)
            .fold(base, |acc, s| weakest(acc, s.confidence))
    }
}

impl ContractGraph {
    /// Every topic hub of the graph with its producer and consumer sites, sorted. `hide` leaves
    /// sites out (the caller's test-file rule); they are counted in [`Channel::hidden`]. A hub
    /// left with no site at all is kept (its key is still a channel the workspace names).
    pub fn event_channels<'g>(&'g self, hide: &dyn Fn(&ContractNode) -> bool) -> Vec<Channel<'g>> {
        let mut hubs: Vec<&ContractNode> = self
            .nodes
            .values()
            .filter(|n| Self::is_hub_like(n))
            .collect();
        hubs.sort_by(|a, b| {
            (Self::hub_key(a), Self::hub_broker(a), a.id).cmp(&(
                Self::hub_key(b),
                Self::hub_broker(b),
                b.id,
            ))
        });
        let index: HashMap<NodeId, usize> =
            hubs.iter().enumerate().map(|(i, h)| (h.id, i)).collect();
        let mut sites: Vec<(Vec<ChannelSite<'g>>, Vec<ChannelSite<'g>>)> =
            vec![(Vec::new(), Vec::new()); hubs.len()];
        for e in &self.edges {
            let (slot, other, producer) = match e.kind {
                EdgeKind::Produces => (index.get(&e.to), e.from, true),
                EdgeKind::Consumes => match (index.get(&e.from), index.get(&e.to)) {
                    (Some(i), _) => (Some(i), e.to, false),
                    (None, Some(i)) => (Some(i), e.from, false),
                    _ => (None, e.from, false),
                },
                _ => continue,
            };
            let (Some(&i), Some(node)) = (slot, self.nodes.get(&other)) else {
                continue;
            };
            if Self::is_hub_like(node) {
                continue;
            }
            let site = ChannelSite {
                node,
                confidence: e.confidence,
            };
            if producer {
                sites[i].0.push(site);
            } else {
                sites[i].1.push(site);
            }
        }
        hubs.iter()
            .zip(sites)
            .map(|(&hub, (mut producers, mut consumers))| {
                let mut hidden = 0;
                for list in [&mut producers, &mut consumers] {
                    list.sort_by(|a, b| node_key(a.node).cmp(&node_key(b.node)));
                    list.dedup_by_key(|s| s.node.id);
                    let before = list.len();
                    list.retain(|s| !hide(s.node));
                    hidden += before - list.len();
                }
                let key = Self::hub_key(hub);
                Channel {
                    hub,
                    key,
                    broker: self.hub_ref(hub).broker,
                    producers,
                    consumers,
                    hidden,
                }
            })
            .collect()
    }
}

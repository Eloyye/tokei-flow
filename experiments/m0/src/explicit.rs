// Fixed topology, compiled once per sweep. Re-evaluate small descriptors each read.
use super::*;
use petgraph::{Direction, algo::toposort, graph::DiGraph};

pub struct Explicit {
    graph: DiGraph<usize, ()>,
    order: Vec<petgraph::graph::NodeIndex>,
    inputs: Vec<Inputs>,
}

impl Probe for Explicit {
    fn new(inputs: &[Inputs]) -> Self {
        // cal, shot, repeats, model, actual player, geometry, flight, event
        let mut graph = DiGraph::new();
        let nodes: Vec<_> = (0..8).map(|i| graph.add_node(i)).collect();
        for (from, to) in [
            (0, 5),
            (5, 6),
            (1, 6),
            (3, 6),
            (4, 6),
            (5, 7),
            (2, 7),
            (3, 7),
            (4, 7),
        ] {
            graph.add_edge(nodes[from], nodes[to], ());
        }
        let order = toposort(&graph, None).unwrap();
        Self {
            graph,
            order,
            inputs: inputs.to_vec(),
        }
    }
    fn set(&mut self, i: usize, input: Inputs) {
        self.inputs[i] = input;
    }
    fn keys(&self, i: usize) -> Keys {
        let [cal, shot, repeats, model, _, actual] = self.inputs[i];
        let mut values = [cal, shot, repeats, model, actual, 0];
        let mut keys = [[0; 4]; 2];
        for &node in &self.order {
            let id = self.graph[node];
            if id == 5 {
                values[5] = values[0] / 2;
            }
            if id >= 6 {
                for parent in self.graph.neighbors_directed(node, Direction::Incoming) {
                    let p = self.graph[parent];
                    let port = match p {
                        5 => 0,
                        1 | 2 => 1,
                        3 => 2,
                        4 => 3,
                        _ => unreachable!(),
                    };
                    keys[id - 6][port] = values[p];
                }
            }
        }
        keys
    }
}

use std::collections;

use crate::app::route;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Path<'a> {
    index: usize,
    segments: &'a [route::Seg],
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
struct StateKey<'a> {
    depth: usize,
    routes: Vec<Path<'a>>,
    mount: Option<usize>,
}

pub(super) struct State {
    pub(super) depth: usize,
    pub(super) accept: Vec<usize>,
    pub(super) literals: Vec<(Vec<u8>, usize)>,
    pub(super) fallback: Option<usize>,
    pub(super) mounts: [Option<usize>; 2],
}

#[derive(Default)]
pub(super) struct Machine {
    pub(super) starts: collections::BTreeMap<route::Method, usize>,
    pub(super) states: Vec<State>,
    pub(super) asterisk: collections::BTreeMap<route::Method, Vec<usize>>,
}

impl Machine {
    pub(super) fn build(plan: &super::Plan) -> Self {
        let mut asterisk = collections::BTreeMap::<route::Method, Vec<usize>>::new();
        let mut keys = collections::BTreeMap::<StateKey<'_>, usize>::new();
        let mut queue = collections::VecDeque::<StateKey<'_>>::new();
        let mut paths = collections::BTreeMap::<route::Method, Vec<Path<'_>>>::new();
        for (index, entry) in plan.routes.iter().enumerate() {
            match entry.target.path() {
                Some(_) if entry.params.is_empty() => continue,
                Some(segments) => paths
                    .entry(entry.method)
                    .or_default()
                    .push(Path { index, segments }),
                None => asterisk.entry(entry.method).or_default().push(index),
            }
        }
        let starts = paths
            .into_iter()
            .map(|(method, routes)| {
                (
                    method,
                    Self::intern(
                        StateKey {
                            depth: 0,
                            routes,
                            mount: None,
                        },
                        &mut keys,
                        &mut queue,
                    ),
                )
            })
            .collect();

        let mut states = Vec::new();
        while let Some(key) = queue.pop_front() {
            let mut accept = Vec::new();
            let mut mount = None;
            let mut params = Vec::new();
            let mut branches = collections::BTreeMap::<&[u8], Vec<Path<'_>>>::new();
            for path in key.routes {
                let Some(segment) = path.segments.get(key.depth) else {
                    if matches!(plan.route(path.index).target, super::Target::Mount(_)) {
                        mount = Some(path.index);
                    } else {
                        accept.push(path.index);
                    }
                    continue;
                };
                if let route::Seg::Literal(name) = segment {
                    let branch = branches.entry(name).or_insert_with(|| {
                        let mut branch = Vec::with_capacity(params.len() + 1);
                        branch.extend_from_slice(&params);
                        branch
                    });
                    branch.push(path);
                } else {
                    for branch in branches.values_mut() {
                        branch.push(path);
                    }
                    params.push(path);
                }
            }
            accept.sort_by_key(|&index| plan.route(index).params.len());
            let nearest = mount.or(key.mount);
            let mut next = |routes| {
                Self::intern(
                    StateKey {
                        depth: key.depth + 1,
                        routes,
                        mount: nearest,
                    },
                    &mut keys,
                    &mut queue,
                )
            };
            let fallback = (!params.is_empty()).then(|| next(params));
            let literals = branches
                .into_iter()
                .map(|(literal, routes)| (literal.to_vec(), next(routes)))
                .collect();
            states.push(State {
                depth: key.depth,
                mounts: [nearest, mount.and(key.mount)],
                accept,
                literals,
                fallback,
            });
        }
        Self {
            starts,
            states,
            asterisk,
        }
    }

    fn intern<'a>(
        key: StateKey<'a>,
        keys: &mut collections::BTreeMap<StateKey<'a>, usize>,
        queue: &mut collections::VecDeque<StateKey<'a>>,
    ) -> usize {
        use collections::btree_map::Entry;

        let id = keys.len();
        match keys.entry(key) {
            Entry::Occupied(slot) => *slot.get(),
            Entry::Vacant(slot) => {
                queue.push_back(slot.key().clone());
                slot.insert(id);
                id
            }
        }
    }
}

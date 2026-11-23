use beam_model_rs::v1::executable_stage_payload::WireCoderSetting;
use beam_model_rs::v1::{Components, Environment, PTransform, ParDoPayload};
use indexmap::IndexSet;
use petgraph::Graph;
use prost::Message;
use uuid::Uuid;

use crate::fusion::pipeline::{ConsumerMetaData, ExecutableNode, PCollectionNode, PTransformNode};
use crate::fusion::refs::{SideInputRef, TimerRef, UserStateRef};
use crate::jobservice::urns;

use std::collections::{BTreeSet, HashMap, HashSet};
use std::hash::{Hash, Hasher};

#[derive(Clone, Debug)]
pub struct ExecutableStage {
    id: String,
    components: Components,
    environment: Environment,
    wire_coder: HashSet<WireCoderSetting>,
    input_pcol: PCollectionNode,
    side_inputs: IndexSet<SideInputRef>,
    user_states: IndexSet<UserStateRef>,
    timers: IndexSet<TimerRef>,
    output_pcols: IndexSet<PCollectionNode>,
    transforms: IndexSet<PTransformNode>,
}

impl ExecutableStage {
    pub fn get_output_pcols(&self) -> &IndexSet<PCollectionNode> {
        &self.output_pcols
    }

    pub fn get_output_pcol_ids(&self) -> HashSet<String> {
        self.output_pcols
            .iter()
            //.map(|pcol| pcol.collection.unique_name.clone())
            .map(|pcol| pcol.id.clone())
            .collect()
    }
}

impl PartialEq for ExecutableStage {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}

impl Eq for ExecutableStage {}

impl Hash for ExecutableStage {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.id.hash(state);
    }
}
impl ExecutableStage {
    pub fn from(
        components: Components,
        environment: Environment,
        wire_coder: HashSet<WireCoderSetting>,
        input_pcol: PCollectionNode,
        side_inputs: IndexSet<SideInputRef>,
        user_states: IndexSet<UserStateRef>,
        timers: IndexSet<TimerRef>,
        output_pcols: IndexSet<PCollectionNode>,
        transforms: IndexSet<PTransformNode>,
    ) -> Self {
        Self {
            id: Uuid::new_v4().to_string(),
            components,
            environment,
            wire_coder,
            input_pcol,
            side_inputs,
            user_states,
            timers,
            output_pcols,
            transforms,
        }
    }

    pub fn id(&self) -> String {
        self.id.clone()
    }

    pub fn transforms(&self) -> IndexSet<PTransformNode> {
        self.transforms.clone()
    }

    pub fn components(&self) -> Components {
        self.components.clone()
    }

    pub fn environment(&self) -> Environment {
        self.environment.clone()
    }

    pub fn wire_coder(&self) -> HashSet<WireCoderSetting> {
        self.wire_coder.clone()
    }

    pub fn input_pcol(&self) -> PCollectionNode {
        self.input_pcol.clone()
    }

    pub fn side_inputs(&self) -> IndexSet<SideInputRef> {
        self.side_inputs.clone()
    }

    pub fn user_states(&self) -> IndexSet<UserStateRef> {
        self.user_states.clone()
    }

    pub fn timers(&self) -> IndexSet<TimerRef> {
        self.timers.clone()
    }

    pub fn output_pcols(&self) -> IndexSet<PCollectionNode> {
        self.output_pcols.clone()
    }

    pub fn ptmap(&self) -> HashMap<String, PTransform> {
        let mut pt_map = HashMap::<String, PTransform>::new();
        for t in &self.transforms {
            pt_map.insert(t.id.clone(), t.transform.clone());
        }

        pt_map
    }

    /*pub fn pcolmap(&self) {
        let pcol_map = HashMap::<String, PCollection>::new();
        //self.
    }*/
    pub fn is_splittable(&self) -> bool {
        self.transforms().iter().any(|t| {
            t.node()
                .spec
                .as_ref()
                .map(|s| urns::beam_urns::SPLITTABLE_PARDO_COMPONENTS.contains(&s.urn.as_str()))
                .unwrap_or(false)
        })
    }

    /// Whether any ParDo in this stage requires ascending event-time input.
    pub fn requires_time_sorted_input(&self) -> bool {
        self.transforms
            .iter()
            .any(|transform| pardo_requires_time_sorted_input(&transform.transform))
    }

    /// Whether this SDK stage is stateless and safe to partition across
    /// multiple concurrent worker bundles without violating Beam semantics.
    ///
    /// Stages with user state, timers, `@RequiresTimeSortedInput`, or SDF
    /// components must not be arbitrarily data-partitioned here. Side inputs
    /// are read-only once produced and remain safe across concurrent bundles.
    pub fn is_stateless_parallelizable(&self) -> bool {
        self.user_states.is_empty()
            && self.timers.is_empty()
            && !self.requires_time_sorted_input()
            && !self.is_splittable()
    }
}

fn pardo_requires_time_sorted_input(transform: &PTransform) -> bool {
    let Some(spec) = transform.spec.as_ref() else {
        return false;
    };
    if spec.urn != urns::beam_urns::PAR_DO_TRANSFORM {
        return false;
    }

    ParDoPayload::decode(spec.payload.as_slice())
        .map(|payload| payload.requires_time_sorted_input)
        .unwrap_or(false)
}

#[derive(Eq, PartialEq, Clone, Hash)]
/// Pairs of PTransfrom and PCollection nodes that is consumed by transfrom
pub struct CollectionConsumers {
    collection: PCollectionNode,
    transform: PTransformNode,
}

impl CollectionConsumers {
    pub fn of(pcol: PCollectionNode, pt: PTransformNode) -> Self {
        Self {
            collection: pcol,
            transform: pt,
        }
    }

    pub fn collection(&self) -> &PCollectionNode {
        &self.collection
    }

    pub fn node(&self) -> &PTransformNode {
        &self.transform
    }
}

impl Ord for CollectionConsumers {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.collection
            .id
            .cmp(&other.collection.id)
            .then_with(|| self.transform.id.cmp(&other.transform.id))
    }
}

impl PartialOrd for CollectionConsumers {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

// Collection of runner and SDK implemented transfroms
pub struct DescendantConsumers {
    /// runner impl
    unfusible: HashSet<PTransformNode>,

    /// SDK impl
    fusible: BTreeSet<CollectionConsumers>,
}

impl DescendantConsumers {
    /// Creates a new `DescendantConsumers` with the given sets.
    pub fn new(unfusible: HashSet<PTransformNode>, fusible: BTreeSet<CollectionConsumers>) -> Self {
        Self { unfusible, fusible }
    }

    /// Returns a reference to the set of unfusible transform nodes.
    pub fn get_unfusible(&self) -> &HashSet<PTransformNode> {
        &self.unfusible
    }

    /// Returns a reference to the set of fusible collection consumers.
    pub fn get_fusible(&self) -> &BTreeSet<CollectionConsumers> {
        &self.fusible
    }
}

#[derive(Clone, PartialEq)]
pub struct SiblingKey {
    pcol: PCollectionNode,
    env: Option<Environment>,
}

impl Eq for SiblingKey {}

impl Hash for SiblingKey {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.pcol.hash(state);
        // Hash based on whether env exists rather than its contents
        // since Environment doesn't implement Hash
        self.env.is_some().hash(state);
    }
}

impl SiblingKey {
    pub fn from(col: &PCollectionNode, env: &Option<Environment>) -> Self {
        Self {
            pcol: col.clone(),
            env: env.clone(),
        }
    }

    pub fn get_input_pcol(&self) -> &PCollectionNode {
        &self.pcol
    }

    pub fn get_env(&self) -> &Option<Environment> {
        &self.env
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SplittableProcessKind {
    ProcessElements,
    ProcessKeyedElements,
    ProcessSizedElementsAndRestrictions,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SplittableExecutionPlan {
    pub initialization_stages: Vec<ExecutableStage>,
    pub process_stage: ExecutableStage,
    pub process_kind: SplittableProcessKind,
}

/// A subgraph of worker nodes that use a splittable ParDo.
///
/// The outer executable graph treats this as one node; `output_pcols` contains
/// only the PCollections that leave the subgraph.
#[derive(Clone)]
pub struct SplittableStage {
    id: String,
    stage: Graph<ExecutableNode, ConsumerMetaData>,
    output_pcols: HashSet<String>,
    plan: SplittableExecutionPlan,
}

impl SplittableStage {
    pub fn new(
        id: String,
        stage: Graph<ExecutableNode, ConsumerMetaData>,
        output_pcols: HashSet<String>,
        plan: SplittableExecutionPlan,
    ) -> Self {
        Self {
            id,
            stage,
            output_pcols,
            plan,
        }
    }

    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn graph(&self) -> &Graph<ExecutableNode, ConsumerMetaData> {
        &self.stage
    }

    pub fn output_pcols(&self) -> &HashSet<String> {
        &self.output_pcols
    }

    pub fn plan(&self) -> &SplittableExecutionPlan {
        &self.plan
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use beam_model_rs::v1::FunctionSpec;

    fn par_do(requires_time_sorted_input: bool) -> PTransform {
        let payload = ParDoPayload {
            requires_time_sorted_input,
            ..Default::default()
        };
        PTransform {
            spec: Some(FunctionSpec {
                urn: urns::beam_urns::PAR_DO_TRANSFORM.to_string(),
                payload: payload.encode_to_vec(),
            }),
            ..Default::default()
        }
    }

    #[test]
    fn detects_pardo_requires_time_sorted_input() {
        assert!(pardo_requires_time_sorted_input(&par_do(true)));
        assert!(!pardo_requires_time_sorted_input(&par_do(false)));
    }
}

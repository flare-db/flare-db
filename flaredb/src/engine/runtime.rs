use std::{
    collections::{BTreeMap, HashMap, HashSet},
    io::Cursor,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::anyhow;
use beam_model_rs::v1::{
    ApiServiceDescriptor, Coder, Components, Elements, FunctionSpec, PTransform, ParDoPayload,
    ProcessBundleDescriptor, RemoteGrpcPort, elements,
};
use bytes::{Buf, BytesMut};
use log::{debug, info};
use prost::Message;
use tokio::sync::{Mutex, mpsc::UnboundedReceiver};

use crate::{
    coders::{
        BeamCoder, StandardBeamCoders, length_prefix_pickled_leaves,
        primitives::{
            BeamWindow, PaneInfo, Timer as WireTimer, TimerCoder, WindowCoder, WindowedValue,
            WindowedValueCoder,
        },
        resolve_length_prefixed_coder_id,
    },
    engine::timer::{TimeDomain, TimerEntry, TimerKey},
    engine::{
        harness::{
            control::{ControlChannel, ControlResponse},
            data::{DataChannel, DataKey, ElementStreamPayload},
        },
        timer::TimerService,
        window::WindowMergeService,
    },
    fusion::{pipeline::ConsumerMetaData, stage::ExecutableStage},
    jobservice::urns::beam_urns,
    store::{
        element_store::{FlareElementStore, PCollectionWriter, WindowedValueStream},
        record::{BeamRecord, PrimitiveValue},
    },
    transforms::{FlareRunnerTransform, SourceProgress},
    utils::batch_size_estimator::{BatchConfig, BatchSizeEstimator},
};

fn sort_windowed_values_by_timestamp(values: &mut [WindowedValue]) {
    values.sort_by_key(|value| value.timestamp_millis);
}

/// Resolve the window coder for a PCollection from its windowing strategy.
pub(crate) fn resolve_window_coder(
    pipeline_components: &Components,
    pipeline_coders: &HashMap<String, Coder>,
    pcollection_id: &str,
) -> anyhow::Result<WindowCoder> {
    let pcollection = pipeline_components
        .pcollections
        .get(pcollection_id)
        .ok_or_else(|| anyhow!("PCollection not found: {pcollection_id}"))?;
    let strategy = pipeline_components
        .windowing_strategies
        .get(&pcollection.windowing_strategy_id);
    let window_coder_id = strategy
        .map(|strategy| strategy.window_coder_id.as_str())
        .filter(|id| !id.is_empty())
        .or_else(|| {
            strategy
                .and_then(|strategy| strategy.window_fn.as_ref())
                .filter(|window_fn| window_fn.urn == "beam:window_fn:fixed_windows:v1")
                .and_then(|_| {
                    pipeline_coders.iter().find_map(|(id, coder)| {
                        (coder.spec.as_ref()?.urn == beam_urns::INTERVAL_WINDOW_CODER)
                            .then_some(id.as_str())
                    })
                })
        })
        .unwrap_or(beam_urns::GLOBAL_WINDOW_CODER);
    WindowCoder::try_from_coder(window_coder_id, pipeline_coders)
}

#[derive(Clone)]
pub struct BundleRuntime {
    control: ControlChannel,
    data: DataChannel,
    store: Arc<FlareElementStore>,
    pipeline_coders: Arc<HashMap<String, Coder>>,
    pipeline_components: Arc<Components>,
    window_merger: Option<Arc<WindowMergeService>>,
    timer_service: Arc<TimerService>,
    source_reports: tokio::sync::mpsc::UnboundedSender<SourceProgress>,
    endpoint: ApiServiceDescriptor,
    registered_stages: Arc<Mutex<HashSet<String>>>,
}

impl BundleRuntime {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        control: ControlChannel,
        data: DataChannel,
        store: Arc<FlareElementStore>,
        pipeline_coders: Arc<HashMap<String, Coder>>,
        pipeline_components: Arc<Components>,
        window_merger: Option<Arc<WindowMergeService>>,
        timer_service: Arc<TimerService>,
        source_reports: tokio::sync::mpsc::UnboundedSender<SourceProgress>,
        endpoint: ApiServiceDescriptor,
        registered_stages: Arc<Mutex<HashSet<String>>>,
    ) -> Self {
        Self {
            control,
            data,
            store,
            pipeline_coders,
            pipeline_components,
            window_merger,
            timer_service,
            source_reports,
            endpoint,
            registered_stages,
        }
    }

    /// Sender for runner-source progress reports (used by `TestStream`).
    pub fn source_reports(&self) -> &tokio::sync::mpsc::UnboundedSender<SourceProgress> {
        &self.source_reports
    }

    pub fn endpoint(&self) -> &ApiServiceDescriptor {
        &self.endpoint
    }

    pub fn timer_service(&self) -> &Arc<TimerService> {
        &self.timer_service
    }

    pub fn control(&mut self) -> &mut ControlChannel {
        &mut self.control
    }

    pub fn data(&self) -> &DataChannel {
        &self.data
    }

    pub fn store(&self) -> &Arc<FlareElementStore> {
        &self.store
    }

    pub fn pipeline_coders(&self) -> &Arc<HashMap<String, Coder>> {
        &self.pipeline_coders
    }

    pub fn pipeline_components(&self) -> &Arc<Components> {
        &self.pipeline_components
    }

    pub fn window_merger(&self) -> Option<Arc<WindowMergeService>> {
        self.window_merger.clone()
    }

    pub fn data_receiver(
        &self,
        data_key: DataKey,
    ) -> Arc<Mutex<UnboundedReceiver<ElementStreamPayload>>> {
        self.data.get_receiver(data_key)
    }

    pub(crate) fn window_coder_for_pcollection(&self, pcollection_id: &str) -> WindowCoder {
        resolve_window_coder(
            self.pipeline_components.as_ref(),
            self.pipeline_coders.as_ref(),
            pcollection_id,
        )
        .unwrap_or_else(|e| panic!("{e}"))
    }

    pub async fn register_bundle(
        &mut self,
        stage: &ExecutableStage,
    ) -> anyhow::Result<ControlResponse> {
        let mut registered_stages = self.registered_stages.lock().await;
        let stage_id = stage.id().to_string();
        if registered_stages.contains(&stage_id) {
            return Ok(ControlResponse::BundleRegistered);
        }

        let endpoint = self.endpoint.clone();

        let transforms = stage_transforms_with_data_boundaries(stage, endpoint.clone());
        let mut components = stage.components();
        // The Python SDK emits several distinguishable coders under the single
        // `pickled_python` URN. Ask the SDK to length-prefix those leaves so the
        // runner can store their bytes opaquely.
        length_prefix_pickled_leaves(&mut components.coders);
        add_stage_data_boundary_coders(
            stage,
            &mut components.coders,
            self.pipeline_components.as_ref(),
        );

        for pcollection in components.pcollections.values_mut() {
            pcollection.coder_id =
                resolve_length_prefixed_coder_id(&pcollection.coder_id, &components.coders);
        }

        // ToDo: validate if we need to pass stage scoped or pipeline scoped values
        let descriptor = ProcessBundleDescriptor {
            id: stage.id().to_string(),
            transforms,
            pcollections: components.pcollections,
            windowing_strategies: components.windowing_strategies,
            coders: components.coders,
            environments: components.environments,
            state_api_service_descriptor: Some(endpoint.clone()),
            timer_api_service_descriptor: Some(endpoint),
        };

        let response = self.control.register_bundle(descriptor).await;
        if response.is_ok() {
            registered_stages.insert(stage_id);
        }
        info!(
            "Registered bundle at worker for descriptor id {}",
            stage.id()
        );
        response
    }

    pub async fn process_output_elements(
        &self,
        receiver: Arc<Mutex<UnboundedReceiver<ElementStreamPayload>>>,
        edge_metadata: ConsumerMetaData,
    ) -> anyhow::Result<()> {
        let store = self.store.clone();
        let pipeline_coders = self.pipeline_coders.clone();

        let mut batch_size_estimator = BatchSizeEstimator::new(BatchConfig {
            min_batch_size: 2,
            ..BatchConfig::default()
        });
        let mut target_batch_size = batch_size_estimator.next_batch_size();

        debug!("Spawned task to process stage's output elements");
        let (wire_coder_id, element_coder) = boundary_element_coder(
            &edge_metadata.coder_id,
            edge_metadata.component_coder.clone(),
            pipeline_coders.as_ref(),
        );
        let logical_element_coder = StandardBeamCoders::from_urn(
            &edge_metadata.coder_id,
            edge_metadata.component_coder.clone(),
            Some(pipeline_coders.as_ref()),
        );
        let decode_structured_payload =
            wire_coder_id != edge_metadata.coder_id && logical_element_coder.is_structured();
        debug!(
            "Decoding with coder_id={}, wire_coder_id={}, structured_payload={}, component_coders={:?}",
            edge_metadata.coder_id,
            wire_coder_id,
            decode_structured_payload,
            edge_metadata.component_coder
        );

        let window_coder = self.window_coder_for_pcollection(&edge_metadata.produced_pcol_id);
        // VoidCoder elements carry no payload, so round-tripping them through
        // `BeamRecord`/Arrow/Paimon is both unnecessary and lossy for the
        // WindowedValue framing. Preserve the original encoded bytes instead.
        let opaque_void = element_coder.is_void();
        let windowed_value_coder =
            WindowedValueCoder::with_window_coder(element_coder, window_coder);

        let mut stream_buffer = BytesMut::new();
        let mut batch = Vec::with_capacity(target_batch_size);
        let pcollection_id = edge_metadata.produced_pcol_id.clone();
        let mut stream_ended = false;
        let mut total_decoded: usize = 0;
        let progress_started = Instant::now();
        let mut next_progress = 1_000_000usize;
        let mut write_time = Duration::ZERO;
        info!("Receiving output elements for {pcollection_id}");

        // One Paimon writer/committer per bundle: every decoded batch is
        // appended to a single table writer and committed exactly once, instead
        // of opening a writer and committing per batch. This keeps Paimon
        // snapshots/data files proportional to *bundles* rather than *batches*
        // and makes the bundle's output atomic (a failed bundle writes nothing).
        let mut writer = PCollectionWriter::new(store.clone(), pcollection_id.clone());

        while !stream_ended {
            let payload = {
                let mut receiver_lock = receiver.lock().await;
                receiver_lock.recv().await
            };
            match payload {
                Some(ElementStreamPayload::Data(data_chunk)) => {
                    stream_buffer.extend_from_slice(&data_chunk.data.data);

                    if data_chunk.data.is_last {
                        stream_ended = true;
                    }

                    // Decode as many complete elements as possible from the buffer.
                    // Elements may span Data message boundaries, when a decode underflows
                    // (panics due to incomplete data), we catch it and wait for more data.
                    loop {
                        if stream_buffer.is_empty() {
                            break;
                        }

                        // Read through a Cursor so stream_buffer is never mutated on panic.
                        let mut cursor = Cursor::new(&stream_buffer[..]);

                        let decode_result = catch_unwind(AssertUnwindSafe(|| {
                            windowed_value_coder.decode(&mut cursor)
                        }));

                        match decode_result {
                            Ok(Ok(mut windowed_value)) => {
                                let consumed = cursor.position() as usize;
                                drop(cursor);
                                if consumed > stream_buffer.len() {
                                    return Err(anyhow!(
                                        "Coder consumed {} bytes from a {} byte buffer while decoding coder_id={} component_coders={:?}",
                                        consumed,
                                        stream_buffer.len(),
                                        edge_metadata.coder_id,
                                        edge_metadata.component_coder
                                    ));
                                }
                                // For VoidCoder PCollections capture the exact
                                // encoded WindowedValue bytes before they are
                                // consumed from the buffer.
                                let opaque_element = if opaque_void {
                                    Some(stream_buffer[..consumed].to_vec())
                                } else {
                                    None
                                };
                                stream_buffer.advance(consumed);

                                if decode_structured_payload {
                                    decode_structured_boundary_value(
                                        &logical_element_coder,
                                        &mut windowed_value,
                                    )?;
                                }

                                total_decoded += 1;
                                if total_decoded >= next_progress {
                                    info!(
                                        "Decoded {total_decoded} output elements for {pcollection_id} in {:?}",
                                        progress_started.elapsed()
                                    );
                                    next_progress = (total_decoded / 1_000_000 + 1) * 1_000_000;
                                }
                                let value = match opaque_element {
                                    Some(raw) => BeamRecord::PRIMITIVE(PrimitiveValue::Bytes(raw)),
                                    None => windowed_value.value.clone(),
                                };
                                batch.push(WindowedValue {
                                    value,
                                    timestamp_millis: windowed_value.timestamp_millis,
                                    windows: windowed_value.windows,
                                    pane: windowed_value.pane,
                                });
                                if batch.len() >= target_batch_size {
                                    let batch_size = batch.len();
                                    let start = Instant::now();
                                    writer.write(std::mem::take(&mut batch)).await?;
                                    let elapsed = start.elapsed();
                                    write_time += elapsed;
                                    batch_size_estimator.record(batch_size, elapsed);
                                    target_batch_size = batch_size_estimator.next_batch_size();
                                }
                            }
                            Ok(Err(coder_err)) => {
                                return Err(anyhow!("Coder decode error: {:?}", coder_err));
                            }
                            Err(_panic) => {
                                if stream_ended {
                                    return Err(anyhow!(
                                        "decode panic with {} leftover bytes after end of stream",
                                        stream_buffer.len()
                                    ));
                                }
                                // Cursor is dropped stream_buffer was never advanced.
                                break;
                            }
                        }
                    }
                }

                Some(ElementStreamPayload::Timers(_timer_chunk)) => {
                    //todo!()
                    debug!("Timers chunk");
                }

                None => {
                    debug!("Receiver channel closed");
                    stream_ended = true;
                }
            }
        }

        if !stream_buffer.is_empty() {
            return Err(anyhow!(
                "{} leftover bytes remain after end of stream — decoded {} elements, {} undecoded bytes discarded",
                stream_buffer.len(),
                batch.len(),
                stream_buffer.len(),
            ));
        }

        // Flush any remaining elements in the batch, then commit the bundle.
        if !batch.is_empty() {
            let batch_size = batch.len();
            let start = Instant::now();
            writer.write(batch).await?;
            let elapsed = start.elapsed();
            write_time += elapsed;
            batch_size_estimator.record(batch_size, elapsed);
        }
        let commit_started = Instant::now();
        writer.commit().await?;
        write_time += commit_started.elapsed();

        info!(
            "Finished decoding output elements: {} total elements for {} in {:?} (paimon_write={:?})",
            total_decoded,
            pcollection_id,
            progress_started.elapsed(),
            write_time,
        );

        Ok(())
    }

    /// Encode a stage's input elements and push them to the worker's source.
    ///
    /// Wire framing (matches how the SDKs themselves write output): the encoded
    /// elements go out on an `Elements.Data` message with `is_last = false`,
    /// followed by an empty `is_last = true` marker. The Python harness drops the
    /// payload of an `is_last` message (it only marks the input done), so a
    /// payload sent with `is_last = true` would be lost; the Java harness decodes
    /// both, so the split framing is the portable-safe choice.
    ///
    /// `timer_endpoints` carries the stage's inbound timer endpoints (see
    /// [`stage_timer_endpoints`]); each is terminated with an empty
    /// `Elements.Timers { is_last = true }` so the harness's `awaitCompletion`
    /// (which waits for data *and* timer endpoints) can return.
    ///
    /// Input is read *incrementally*: the first bundle for a stage delivers the
    /// whole input PCollection, and a later (re-run) bundle delivers only the
    /// rows the upstream stage appended since. `consumer_transform_id` (the
    /// stage's `.../source` id) is the reader identity for that cursor, so a
    /// re-run never re-delivers elements the stage already saw.
    ///
    /// When `requires_time_sorted_input` is set, the input is materialized and
    /// sorted by event timestamp before it is sent to the SDK harness. The
    /// portable Fn API does not state that bundles are time ordered, so the
    /// runner must provide this guarantee for `@RequiresTimeSortedInput`.
    pub async fn process_input_elements(
        &self,
        input_instruction_id: String,
        consumer_transform_id: String,
        input_pcollection_id: String,
        input_coder_id: String,
        input_component_coder_ids: Option<Vec<String>>,
        timer_endpoints: Vec<(String, String)>,
        window_expiration_timers: Vec<(String, String)>,
        requires_time_sorted_input: bool,
    ) -> anyhow::Result<usize> {
        self.process_input_elements_inner(
            input_instruction_id,
            consumer_transform_id,
            input_pcollection_id,
            input_coder_id,
            input_component_coder_ids,
            timer_endpoints,
            window_expiration_timers,
            requires_time_sorted_input,
            None,
        )
        .await
    }

    /// Stream a pre-planned partition of a PCollection into one SDK bundle.
    pub async fn process_input_stream(
        &self,
        input_instruction_id: String,
        consumer_transform_id: String,
        input_pcollection_id: String,
        input_coder_id: String,
        input_component_coder_ids: Option<Vec<String>>,
        timer_endpoints: Vec<(String, String)>,
        input_stream: WindowedValueStream,
    ) -> anyhow::Result<usize> {
        self.process_input_elements_inner(
            input_instruction_id,
            consumer_transform_id,
            input_pcollection_id,
            input_coder_id,
            input_component_coder_ids,
            timer_endpoints,
            Vec::new(),
            false,
            Some(input_stream),
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn process_input_elements_inner(
        &self,
        input_instruction_id: String,
        consumer_transform_id: String,
        input_pcollection_id: String,
        input_coder_id: String,
        input_component_coder_ids: Option<Vec<String>>,
        timer_endpoints: Vec<(String, String)>,
        window_expiration_timers: Vec<(String, String)>,
        requires_time_sorted_input: bool,
        preplanned_stream: Option<WindowedValueStream>,
    ) -> anyhow::Result<usize> {
        debug!("Spawned task to send stage's input elements to worker");
        debug!(
            "Sending input elements: instruction_id={}, transform_id={}",
            input_instruction_id, consumer_transform_id,
        );

        let (wire_coder_id, wire_element_coder) = boundary_element_coder(
            &input_coder_id,
            input_component_coder_ids.clone(),
            self.pipeline_coders.as_ref(),
        );
        debug!(
            "Input element coder: {} (wire coder: {})",
            input_coder_id, wire_coder_id
        );

        let logical_element_coder = StandardBeamCoders::from_urn(
            input_coder_id.as_str(),
            input_component_coder_ids.clone(),
            Some(self.pipeline_coders.as_ref()),
        );
        let encode_structured_payload =
            wire_coder_id != input_coder_id && logical_element_coder.is_structured();

        let opaque_void = logical_element_coder.is_void();
        let window_coder = self.window_coder_for_pcollection(&input_pcollection_id);
        let windowed_value_coder =
            WindowedValueCoder::with_window_coder(wire_element_coder, window_coder);

        if opaque_void {
            debug!(
                "VoidCoder pcollection {}: forwarding opaque element(s) unchanged",
                input_pcollection_id
            );
        }

        // Stream the PCollection's windowed values batch-by-batch (one Arrow batch
        // at a time) so a large input is never fully decoded into memory before
        // encoding begins. Each decoded batch is then encoded and sent out in
        // dynamically-sized chunks via the batch-size estimator — mirroring
        // `process_output_elements` — rather than as one giant `Elements` message.
        //
        // A time-sorted ParDo is the exception: ordering has to span all Arrow
        // batches, so materialize that input once and sort it before encoding.
        let mut ordered_input = if requires_time_sorted_input {
            let mut values = self
                .store
                .scan_windowed_values_since(&consumer_transform_id, &input_pcollection_id)
                .await?;
            sort_windowed_values_by_timestamp(&mut values);
            Some(values)
        } else {
            None
        };
        let mut input = if let Some(stream) = preplanned_stream {
            Some(stream)
        } else if ordered_input.is_none() {
            Some(
                self.store
                    .stream_windowed_values_since(
                        consumer_transform_id.clone(),
                        input_pcollection_id.clone(),
                    )
                    .await?,
            )
        } else {
            None
        };

        let mut batch_size_estimator = BatchSizeEstimator::new(BatchConfig {
            min_batch_size: 2,
            ..BatchConfig::default()
        });
        let mut target_batch_size = batch_size_estimator.next_batch_size();
        let mut encoded = BytesMut::new();
        let mut batch_len = 0usize;
        let mut total_sent = 0usize;

        loop {
            let values = if let Some(values) = ordered_input.take() {
                values
            } else if let Some(input) = input.as_mut() {
                let Some(values) = input.next_batch().await? else {
                    break;
                };
                values
            } else {
                break;
            };
            let mut window_expiration_entries = HashMap::new();
            for mut element in values {
                for entry in window_expiration_timer_entries(
                    &element,
                    &logical_element_coder,
                    &window_expiration_timers,
                )? {
                    window_expiration_entries.insert(entry.key.storage_key(), Some(entry));
                }
                if opaque_void {
                    match element.value {
                        BeamRecord::PRIMITIVE(PrimitiveValue::Bytes(raw)) => {
                            encoded.extend_from_slice(&raw);
                        }
                        other => {
                            return Err(anyhow!(
                                "expected opaque bytes for VoidCoder pcollection {}, found {:?}",
                                input_pcollection_id,
                                other
                            ));
                        }
                    }
                } else if encode_structured_payload {
                    encode_structured_boundary_value(&logical_element_coder, &mut element)?;
                    windowed_value_coder.encode(element, &mut encoded);
                } else {
                    windowed_value_coder.encode(element, &mut encoded);
                }
                batch_len += 1;
                total_sent += 1;

                if batch_len >= target_batch_size {
                    let data = std::mem::take(&mut encoded).freeze().to_vec();
                    let start = Instant::now();
                    self.data
                        .send_elements(Elements {
                            data: vec![elements::Data {
                                instruction_id: input_instruction_id.clone(),
                                transform_id: consumer_transform_id.clone(),
                                data,
                                is_last: false,
                            }],
                            timers: Vec::new(),
                        })
                        .await?;
                    batch_size_estimator.record(batch_len, start.elapsed());
                    target_batch_size = batch_size_estimator.next_batch_size();
                    batch_len = 0;
                }
            }
            self.timer_service.apply(&window_expiration_entries).await?;
        }

        // Flush any trailing elements, then terminate the stream.
        if batch_len > 0 {
            let data = std::mem::take(&mut encoded).freeze().to_vec();
            let start = Instant::now();
            self.data
                .send_elements(Elements {
                    data: vec![elements::Data {
                        instruction_id: input_instruction_id.clone(),
                        transform_id: consumer_transform_id.clone(),
                        data,
                        is_last: false,
                    }],
                    timers: Vec::new(),
                })
                .await?;
            batch_size_estimator.record(batch_len, start.elapsed());
        }
        info!(
            "Finished sending {total_sent} input elements for {input_pcollection_id} to worker stage {consumer_transform_id}"
        );

        // Terminate the stage's inbound timer endpoints before the data
        // terminator, so the harness's awaited completion covers both.
        let timers: Vec<elements::Timers> = timer_endpoints
            .into_iter()
            .map(|(transform_id, timer_family_id)| {
                debug!(
                    "Terminating inbound timer endpoint: instruction_id={}, transform_id={}, timer_family_id={}",
                    input_instruction_id, transform_id, timer_family_id
                );
                elements::Timers {
                    instruction_id: input_instruction_id.clone(),
                    transform_id,
                    timer_family_id,
                    timers: Vec::new(),
                    is_last: true,
                }
            })
            .collect();

        // Wire framing must satisfy both SDK harnesses:
        // - Python (`data_plane.py` `input_elements`) never yields the payload of an
        //   `is_last` Data message; it only marks the input done.
        // - Java (`BeamFnDataInboundObserver.multiplexElements`) decodes the payload
        //   first, then marks the input done.
        // Sending the elements separately with `is_last = false` followed by an empty
        // `is_last = true` terminator is the portable-safe framing, and the only one
        // the Python harness accepts.
        let data = vec![elements::Data {
            instruction_id: input_instruction_id,
            transform_id: consumer_transform_id,
            data: Vec::new(),
            is_last: true,
        }];

        self.data.send_elements(Elements { data, timers }).await?;
        debug!("Finished sending input elements to worker");
        Ok(total_sent)
    }

    /// Terminate a bundle's input endpoints without sending any data.
    ///
    /// Used for a timer-only bundle: the stage must run just its `@OnTimer`, so
    /// its PCollection input must not be re-delivered.
    pub async fn terminate_bundle_input(
        &self,
        instruction_id: String,
        consumer_transform_id: String,
        timer_endpoints: Vec<(String, String)>,
    ) -> anyhow::Result<()> {
        let timers: Vec<elements::Timers> = timer_endpoints
            .into_iter()
            .map(|(transform_id, timer_family_id)| elements::Timers {
                instruction_id: instruction_id.clone(),
                transform_id,
                timer_family_id,
                timers: Vec::new(),
                is_last: true,
            })
            .collect();
        let data = vec![elements::Data {
            instruction_id,
            transform_id: consumer_transform_id,
            data: Vec::new(),
            is_last: true,
        }];
        self.data.send_elements(Elements { data, timers }).await
    }

    /// Consume a stage's inbound `Elements.Timers` chunks, persisting each timer
    /// (set replaces, clear deletes) until that family's stream ends.
    pub async fn process_timer_elements(
        &self,
        transform_id: String,
        timer_family_id: String,
        receiver: Arc<Mutex<UnboundedReceiver<ElementStreamPayload>>>,
    ) -> anyhow::Result<()> {
        let Some((coder, domain)) = resolve_timer_family(
            &self.pipeline_components,
            &self.pipeline_coders,
            &transform_id,
            &timer_family_id,
        ) else {
            log::warn!(
                "no timer coder resolved for {transform_id}/{timer_family_id}; timers dropped"
            );
            return Ok(());
        };

        info!(
            "timer receive: transform_id={transform_id}, timer_family_id={timer_family_id}, domain={domain:?}"
        );

        drain_timer_elements(
            &coder,
            domain,
            &transform_id,
            &timer_family_id,
            &self.timer_service,
            receiver,
        )
        .await;
        Ok(())
    }

    /// Send fired timers to the worker as `Elements.Timers`, grouped by
    /// `(transform, family)`.
    ///
    /// Call this before the input terminator (sent by
    /// [`Self::process_input_elements`]) so the harness observes the timers
    /// before the endpoint closes.
    pub async fn send_fired_timers(
        &self,
        instruction_id: &str,
        timers: &[TimerEntry],
    ) -> anyhow::Result<()> {
        if timers.is_empty() {
            return Ok(());
        }

        let mut groups: BTreeMap<(String, String), Vec<&TimerEntry>> = BTreeMap::new();
        for entry in timers {
            groups
                .entry((
                    entry.key.transform_id.clone(),
                    entry.key.timer_family_id.clone(),
                ))
                .or_default()
                .push(entry);
        }

        let mut messages = Vec::new();
        for ((transform_id, timer_family_id), entries) in groups {
            let Some((coder, _)) = resolve_timer_family(
                &self.pipeline_components,
                &self.pipeline_coders,
                &transform_id,
                &timer_family_id,
            ) else {
                log::warn!(
                    "no timer coder for {transform_id}/{timer_family_id}; fired timers dropped"
                );
                continue;
            };
            let mut bytes = Vec::new();
            for entry in entries {
                if let Some(wire) = timer_to_wire(entry) {
                    coder.encode_into(&wire, &mut bytes);
                }
            }
            messages.push(elements::Timers {
                instruction_id: instruction_id.to_string(),
                transform_id,
                timer_family_id,
                timers: bytes,
                is_last: false,
            });
        }

        if !messages.is_empty() {
            self.data
                .send_elements(Elements {
                    data: Vec::new(),
                    timers: messages,
                })
                .await?;
        }
        Ok(())
    }
}

/// Resolve a timer family's key/window coders and time domain from its
/// transform's `ParDoPayload.timer_family_specs`.
///
/// Free function (rather than a [`BundleRuntime`] method) so the resolution can
/// be unit-tested against a hand-built `Components`/coder map, without harness
/// channels. Returns `None` when the transform, family, coder or domain is
/// unknown, in which case the caller drops the timers.
fn resolve_timer_family(
    components: &Components,
    coders: &HashMap<String, Coder>,
    transform_id: &str,
    timer_family_id: &str,
) -> Option<(TimerCoder, TimeDomain)> {
    let transform = components.transforms.get(transform_id)?;
    let payload = transform
        .spec
        .as_ref()
        .and_then(|spec| ParDoPayload::decode(spec.payload.as_slice()).ok())?;
    let family = payload.timer_family_specs.get(timer_family_id)?;
    let domain = match family.time_domain {
        1 => TimeDomain::EventTime,
        2 => TimeDomain::ProcessingTime,
        _ => return None,
    };

    let coder = coders.get(&family.timer_family_coder_id)?;
    let spec = coder.spec.as_ref()?;
    if spec.urn == beam_urns::TIMER_CODER {
        // `beam:coder:timer:v1` components are [key coder, window coder].
        let key_id = coder.component_coder_ids.first()?;
        let window_id = coder.component_coder_ids.get(1)?;
        let key_coder = StandardBeamCoders::from_urn(key_id, None, Some(coders));
        let window_coder = WindowCoder::try_from_coder(window_id, coders).ok()?;
        Some((TimerCoder::new(key_coder, window_coder), domain))
    } else {
        // Some SDKs register the key coder directly; assume a global window.
        let key_coder = StandardBeamCoders::from_urn(
            &family.timer_family_coder_id,
            Some(coder.component_coder_ids.clone()),
            Some(coders),
        );
        Some((TimerCoder::new(key_coder, WindowCoder::Global), domain))
    }
}

/// Decode a stage's inbound timer stream and persist each timer into the
/// [`TimerService`] (a set replaces, a clear deletes), until the family's stream
/// ends (`is_last`) or the channel closes.
///
/// Split out of [`BundleRuntime::process_timer_elements`] so the decode →
/// persist path can be tested against a real `TimerService` and receiver,
/// without constructing harness channels. Returns the number of timers decoded
/// (sets plus clears).
async fn drain_timer_elements(
    coder: &TimerCoder,
    domain: TimeDomain,
    transform_id: &str,
    timer_family_id: &str,
    timer_service: &TimerService,
    receiver: Arc<Mutex<UnboundedReceiver<ElementStreamPayload>>>,
) -> usize {
    // A stateful bundle can set thousands of timers. Persisting each with its own
    // durable commit makes the bundle miss its deadline (N3: 1135 timers ≈ 43s), so
    // accumulate the chunk's last write per key and commit the batch together.
    const FLUSH_EVERY: usize = 512;
    let mut pending: HashMap<Vec<u8>, Option<TimerEntry>> = HashMap::new();
    let mut total = 0usize;

    loop {
        let payload = {
            let mut guard = receiver.lock().await;
            guard.recv().await
        };
        match payload {
            Some(ElementStreamPayload::Timers(chunk)) => {
                debug!(
                    "timer chunk received: transform_id={}, timer_family_id={}, is_last={}, bytes={}",
                    chunk.timers.transform_id,
                    chunk.timers.timer_family_id,
                    chunk.timers.is_last,
                    chunk.timers.timers.len()
                );
                let mut buf: &[u8] = &chunk.timers.timers;
                while !buf.is_empty() {
                    match coder.decode(&mut buf) {
                        Ok(timer) => {
                            total += 1;
                            let entry = timer_entry(transform_id, timer_family_id, &timer, domain);
                            let key = entry.key.storage_key();
                            if timer.clear {
                                debug!("timer clear: key={:?}", entry.key.user_key);
                                pending.insert(key, None);
                            } else {
                                debug!(
                                    "timer set: key={:?}, window={}, fire_timestamp={}, hold_timestamp={}",
                                    entry.key.user_key,
                                    entry.key.window,
                                    entry.fire_timestamp,
                                    entry.hold_timestamp
                                );
                                pending.insert(key, Some(entry));
                            }
                        }
                        Err(e) => {
                            log::warn!(
                                "failed to decode timer for {transform_id}/{timer_family_id}: {e}"
                            );
                            break;
                        }
                    }
                }
                let is_last = chunk.timers.is_last;
                if is_last || pending.len() >= FLUSH_EVERY {
                    flush_timers(timer_service, &mut pending, transform_id, timer_family_id).await;
                }
                if is_last {
                    return total;
                }
            }
            Some(ElementStreamPayload::Data(_)) => {}
            None => {
                flush_timers(timer_service, &mut pending, transform_id, timer_family_id).await;
                return total;
            }
        }
    }
}

/// Commit the accumulated timer writes for one endpoint in a single durable batch.
async fn flush_timers(
    timer_service: &TimerService,
    pending: &mut HashMap<Vec<u8>, Option<TimerEntry>>,
    transform_id: &str,
    timer_family_id: &str,
) {
    if pending.is_empty() {
        return;
    }
    let count = pending.len();
    let started = std::time::Instant::now();
    match timer_service.apply(pending).await {
        Ok(()) => info!(
            "persisted {count} timer(s) for {transform_id}/{timer_family_id} in {}ms",
            started.elapsed().as_millis()
        ),
        Err(e) => {
            log::warn!(
                "failed to persist {count} timer(s) for {transform_id}/{timer_family_id}: {e}"
            )
        }
    }
    pending.clear();
}

/// Build a storage [`TimerEntry`] from a decoded wire timer.
fn timer_entry(
    transform_id: &str,
    timer_family_id: &str,
    timer: &WireTimer,
    domain: TimeDomain,
) -> TimerEntry {
    let window = timer
        .windows
        .first()
        .map(|window| window.canonical_key())
        .unwrap_or_else(|| "global".to_string());
    TimerEntry {
        key: TimerKey {
            transform_id: transform_id.to_string(),
            timer_family_id: timer_family_id.to_string(),
            tag: timer.tag.clone(),
            window,
            user_key: timer.user_key.clone(),
        },
        domain,
        fire_timestamp: timer.fire_timestamp,
        hold_timestamp: timer.hold_timestamp,
    }
}

/// Rebuild the wire timer for a fired [`TimerEntry`].
fn timer_to_wire(entry: &TimerEntry) -> Option<WireTimer> {
    let window = BeamWindow::from_canonical_key(&entry.key.window)?;
    Some(WireTimer {
        user_key: entry.key.user_key.clone(),
        tag: entry.key.tag.clone(),
        windows: vec![window],
        clear: false,
        fire_timestamp: entry.fire_timestamp,
        hold_timestamp: entry.hold_timestamp,
        pane: PaneInfo::no_firing(),
    })
}

pub fn metadata_pcollection_id(metadata: Option<&ConsumerMetaData>) -> String {
    metadata
        .expect("Runner node must have at least one available metadata source")
        .produced_pcol_id
        .clone()
}

pub fn runner_output_pcollection_id(
    runner_transform: &FlareRunnerTransform,
    output_metadata: Option<&ConsumerMetaData>,
) -> String {
    output_metadata
        .map(|meta| meta.produced_pcol_id.clone())
        .or_else(|| runner_transform.output_pcol_ids().into_iter().next())
        .expect("Runner transform must have an output pcollection id")
}

pub fn runner_consumer_transform_id(
    input_metadata: Option<&ConsumerMetaData>,
    output_metadata: Option<&ConsumerMetaData>,
) -> String {
    output_metadata
        .or(input_metadata)
        .expect("Runner node must have available transform metadata")
        .consumer_transfrom_id
        .clone()
}

pub fn stage_source_transform_id(stage: &ExecutableStage) -> String {
    format!("{}/source", stage.id())
}

pub fn stage_sink_transform_id(stage: &ExecutableStage, pcollection_id: &str) -> String {
    format!("{}/sink/{}", stage.id(), pcollection_id)
}

pub fn remote_grpc_port(endpoint: ApiServiceDescriptor, coder_id: String) -> RemoteGrpcPort {
    RemoteGrpcPort {
        api_service_descriptor: Some(endpoint),
        coder_id,
    }
}

pub fn global_window_coder_id(stage: &ExecutableStage) -> String {
    format!("{}/global_window", stage.id())
}

pub fn windowed_value_coder_id(stage: &ExecutableStage, pcollection_id: &str) -> String {
    format!("{}/windowed_value/{}", stage.id(), pcollection_id)
}

/// Resolve the coder used on an Fn Data boundary.
///
/// The logical PCollection coder remains attached to the PCollection for SDK schema/type
/// introspection. When FlareDB adds a `_lp` sibling for opaque boundary framing, both sides of
/// the Data channel must use that sibling.
fn boundary_element_coder(
    coder_id: &str,
    component_coder_ids: Option<Vec<String>>,
    pipeline_coders: &HashMap<String, Coder>,
) -> (String, StandardBeamCoders) {
    let wire_coder_id = resolve_length_prefixed_coder_id(coder_id, pipeline_coders);
    let coder =
        StandardBeamCoders::from_urn(&wire_coder_id, component_coder_ids, Some(pipeline_coders));
    (wire_coder_id, coder)
}

fn decode_structured_boundary_value(
    logical_coder: &StandardBeamCoders,
    value: &mut WindowedValue,
) -> anyhow::Result<()> {
    let BeamRecord::PRIMITIVE(PrimitiveValue::Bytes(payload)) = &value.value else {
        return Err(anyhow!(
            "length-prefixed boundary coder did not produce opaque bytes"
        ));
    };
    let mut cursor = Cursor::new(payload.as_slice());
    let decoded = logical_coder
        .decode(&mut cursor)
        .map_err(|err| anyhow!("logical boundary coder failed: {err}"))?;
    if cursor.position() as usize != payload.len() {
        return Err(anyhow!(
            "logical boundary coder did not consume its complete payload"
        ));
    }
    value.value = decoded;
    Ok(())
}

fn encode_structured_boundary_value(
    logical_coder: &StandardBeamCoders,
    value: &mut WindowedValue,
) -> anyhow::Result<()> {
    let mut payload = Vec::new();
    logical_coder.encode(value.value.clone(), &mut payload);
    value.value = BeamRecord::PRIMITIVE(PrimitiveValue::Bytes(payload));
    Ok(())
}

/// Adds a Beam `windowed_value:v1` coder whose components are the element
/// coder followed by the PCollection's window coder.
pub fn insert_windowed_value_coder(
    coders: &mut HashMap<String, Coder>,
    windowed_value_coder_id: String,
    element_coder_id: String,
    window_coder_id: String,
) {
    if window_coder_id.ends_with("/global_window") {
        coders.entry(window_coder_id.clone()).or_insert(Coder {
            spec: Some(FunctionSpec {
                urn: beam_urns::GLOBAL_WINDOW_CODER.to_string(),
                payload: Vec::new(),
            }),
            component_coder_ids: Vec::new(),
        });
    }

    coders.insert(
        windowed_value_coder_id,
        Coder {
            spec: Some(FunctionSpec {
                urn: beam_urns::WINDOWED_VALUE_CODER.to_string(),
                payload: Vec::new(),
            }),
            // Beam defines these components as element coder, then window coder.
            component_coder_ids: vec![element_coder_id, window_coder_id],
        },
    );
}

fn stage_window_coder_id(
    stage: &ExecutableStage,
    pcollection_id: &str,
    pipeline_components: &Components,
) -> String {
    let components = pipeline_components;
    let pcollection = components
        .pcollections
        .get(pcollection_id)
        .unwrap_or_else(|| panic!("PCollection not found: {pcollection_id}"));
    let strategy = components
        .windowing_strategies
        .get(&pcollection.windowing_strategy_id);
    let window_coder_id = strategy
        .map(|strategy| strategy.window_coder_id.clone())
        .filter(|id| !id.is_empty())
        .or_else(|| {
            strategy
                .and_then(|strategy| strategy.window_fn.as_ref())
                .filter(|window_fn| window_fn.urn == "beam:window_fn:fixed_windows:v1")
                .and_then(|_| {
                    components.coders.iter().find_map(|(id, coder)| {
                        (coder.spec.as_ref()?.urn == beam_urns::INTERVAL_WINDOW_CODER)
                            .then_some(id.clone())
                    })
                })
        });
    let resolved = window_coder_id.unwrap_or_else(|| format!("{}/global_window", stage.id()));
    debug!(
        "Resolved boundary window coder: stage={}, pcollection={}, strategy={}, window_coder_id={}",
        stage.id(),
        pcollection_id,
        pcollection.windowing_strategy_id,
        resolved
    );
    resolved
}

/// Registers windowed-value source/sink coders for a stage's input and output
/// PCollections.
///
/// The window coder is resolved from the pipeline's
/// `PCollection → WindowingStrategy → window_coder_id` path. Element coder ids
/// are resolved through [`resolve_length_prefixed_coder_id`] so opaque leaves
/// that the runner asked the SDK to length-prefix are referenced by their
/// wrapper.
pub fn add_stage_data_boundary_coders(
    stage: &ExecutableStage,
    coders: &mut HashMap<String, Coder>,
    pipeline_components: &Components,
) {
    let input_pcol = stage.input_pcol();

    insert_windowed_value_coder(
        coders,
        windowed_value_coder_id(stage, input_pcol.id()),
        resolve_length_prefixed_coder_id(&input_pcol.node().coder_id, coders),
        stage_window_coder_id(stage, input_pcol.id(), pipeline_components),
    );

    for output_pcol in stage.output_pcols() {
        insert_windowed_value_coder(
            coders,
            windowed_value_coder_id(stage, output_pcol.id()),
            resolve_length_prefixed_coder_id(&output_pcol.node().coder_id, coders),
            stage_window_coder_id(stage, output_pcol.id(), pipeline_components),
        );
    }
}

/// Add stage's source and sink boundary( basically tells the worker where a stage begins and ends)
pub fn stage_transforms_with_data_boundaries(
    stage: &ExecutableStage,
    endpoint: ApiServiceDescriptor,
) -> HashMap<String, PTransform> {
    let mut transforms = stage.ptmap();

    let input_pcol = stage.input_pcol();
    let source_id = stage_source_transform_id(stage);
    let input_element_coder_id = input_pcol.node().coder_id.clone();
    let input_wire_coder_id = windowed_value_coder_id(stage, input_pcol.id());
    debug!(
        "Adding SDK stage source transform: id={}, output_pcollection={}, element_coder_id={}, wire_coder_id={}",
        source_id,
        input_pcol.id(),
        input_element_coder_id,
        input_wire_coder_id
    );
    transforms.insert(
        source_id.clone(),
        PTransform {
            unique_name: source_id.clone(),
            spec: Some(FunctionSpec {
                urn: beam_urns::BEAM_SOURCE.to_string(),
                payload: remote_grpc_port(endpoint.clone(), input_wire_coder_id).encode_to_vec(),
            }),
            inputs: HashMap::new(),
            outputs: HashMap::from([("local_output".to_string(), input_pcol.id().clone())]),
            ..Default::default()
        },
    );

    if stage.output_pcols().is_empty() {
        debug!(
            "Stage {} has no boundary output PCollections: every output is consumed inside the stage (fused downstream) or is terminal, so no sink transform is registered",
            stage.id()
        );
    }

    for output_pcol in stage.output_pcols() {
        let sink_id = stage_sink_transform_id(stage, output_pcol.id());
        let output_element_coder_id = output_pcol.node().coder_id.clone();
        let output_wire_coder_id = windowed_value_coder_id(stage, output_pcol.id());
        debug!(
            "Adding SDK stage sink transform: id={}, input_pcollection={}, element_coder_id={}, wire_coder_id={}",
            sink_id,
            output_pcol.id(),
            output_element_coder_id,
            output_wire_coder_id
        );
        transforms.insert(
            sink_id.clone(),
            PTransform {
                unique_name: sink_id.clone(),
                spec: Some(FunctionSpec {
                    urn: beam_urns::BEAM_SINK.to_string(),
                    payload: remote_grpc_port(endpoint.clone(), output_wire_coder_id)
                        .encode_to_vec(),
                }),
                // it may not be right to add the "local_input".to_string() as key, we need to
                // get the actualcollection's key from compos and insert
                inputs: HashMap::from([("local_input".to_string(), output_pcol.id().clone())]),
                outputs: HashMap::new(),
                ..Default::default()
            },
        );
    }

    transforms
}

/// The inbound timer endpoints `(transform_id, timer_family_id)` a stage's harness
/// registers for user timers (`@OnTimer`), derived from the timer families the
/// stage's `ParDo` declares (`ParDoPayload.timer_family_specs`).
///
/// The SDK harness blocks in `awaitCompletion` until *every* inbound endpoint —
/// data **and** timers — receives an `is_last`, so the runner has to terminate
/// these explicitly; otherwise the bundle hangs even though all data was sent and
/// all state reads were answered.
pub fn stage_timer_endpoints(stage: &ExecutableStage) -> Vec<(String, String)> {
    stage
        .timers()
        .iter()
        .map(|timer| {
            (
                timer.transform().id().clone(),
                timer.local_name().to_string(),
            )
        })
        .collect()
}

/// Timer families whose expiry callback is managed by the runner rather than
/// explicitly set by user code.
pub fn stage_window_expiration_timers(stage: &ExecutableStage) -> Vec<(String, String)> {
    stage
        .transforms()
        .iter()
        .filter_map(|transform| {
            let spec = transform.node().spec.as_ref()?;
            let payload = ParDoPayload::decode(spec.payload.as_slice()).ok()?;
            let timer_family = payload.on_window_expiration_timer_family_spec;
            (!timer_family.is_empty()).then(|| (transform.id().clone(), timer_family))
        })
        .collect()
}

/// Build the runner-managed event-time timers required by
/// `@OnWindowExpiration`. The SDK does not emit these timers; the runner creates
/// one per input window at that window's maximum timestamp.
fn window_expiration_timer_entries(
    element: &WindowedValue,
    element_coder: &StandardBeamCoders,
    timers: &[(String, String)],
) -> anyhow::Result<Vec<TimerEntry>> {
    if timers.is_empty() {
        return Ok(Vec::new());
    }
    let key = match &element.value {
        BeamRecord::KV(kv) => &kv.key,
        other => {
            return Err(anyhow!(
                "OnWindowExpiration requires keyed input, found {other:?}"
            ));
        }
    };
    let mut user_key = Vec::new();
    element_coder.key_coder().encode_key(key, &mut user_key);

    let mut entries = Vec::new();
    for window in &element.windows {
        let fire_timestamp = window.max_timestamp_millis();
        for (transform_id, timer_family_id) in timers {
            entries.push(TimerEntry {
                key: TimerKey {
                    transform_id: transform_id.clone(),
                    timer_family_id: timer_family_id.clone(),
                    tag: String::new(),
                    window: window.canonical_key(),
                    user_key: user_key.clone(),
                },
                domain: TimeDomain::EventTime,
                fire_timestamp,
                hold_timestamp: fire_timestamp,
            });
        }
    }
    Ok(entries)
}

#[cfg(test)]
mod boundary_coder_tests {
    use super::*;
    use crate::coders::primitives::{JavaOpaqueCoder, StringUtf8Coder, VarInt32Coder};
    use crate::store::record::BeamKV;

    #[test]
    fn data_boundary_uses_length_prefixed_sibling() {
        let mut coders = HashMap::new();
        coders.insert(
            "KvCoder1".to_string(),
            Coder {
                spec: Some(FunctionSpec {
                    urn: beam_urns::KV_CODER.to_string(),
                    payload: Vec::new(),
                }),
                component_coder_ids: vec!["StringUtf8Coder".to_string(), "SchemaCoder".to_string()],
            },
        );
        coders.insert(
            "KvCoder1_lp".to_string(),
            Coder {
                spec: Some(FunctionSpec {
                    urn: beam_urns::LENGTH_PREFIX_CODER.to_string(),
                    payload: Vec::new(),
                }),
                component_coder_ids: vec!["KvCoder1".to_string()],
            },
        );

        let (wire_coder_id, coder) = boundary_element_coder("KvCoder1", None, &coders);

        assert_eq!(wire_coder_id, "KvCoder1_lp");
        assert!(matches!(coder, StandardBeamCoders::LengthPrefix(_)));
    }

    #[test]
    fn structured_boundary_payload_roundtrips_through_length_prefix() {
        let logical_coder = StandardBeamCoders::Kv(
            Box::new(StandardBeamCoders::StringUtf8(StringUtf8Coder)),
            Box::new(StandardBeamCoders::VarInt32(VarInt32Coder)),
        );
        let original = BeamRecord::KV(BeamKV {
            key: PrimitiveValue::String("key".to_string()),
            value: Box::new(BeamRecord::PRIMITIVE(PrimitiveValue::Int64(7))),
        });
        let mut value = WindowedValue {
            value: original.clone(),
            timestamp_millis: 0,
            windows: vec![BeamWindow::Global],
            pane: PaneInfo::no_firing(),
        };

        encode_structured_boundary_value(&logical_coder, &mut value).unwrap();
        let wire_coder = WindowedValueCoder::with_window_coder(
            StandardBeamCoders::LengthPrefix(crate::coders::primitives::LengthPrefixCoder),
            WindowCoder::Global,
        );
        let mut wire = BytesMut::new();
        wire_coder.encode(value, &mut wire);

        let mut wire = wire.freeze();
        let mut decoded = wire_coder.decode(&mut wire).unwrap();
        decode_structured_boundary_value(&logical_coder, &mut decoded).unwrap();
        assert_eq!(decoded.value, original);
    }

    #[test]
    fn opaque_java_value_consumes_the_remaining_kv_payload() {
        let logical_coder = StandardBeamCoders::Kv(
            Box::new(StandardBeamCoders::StringUtf8(StringUtf8Coder)),
            Box::new(StandardBeamCoders::JavaOpaque(JavaOpaqueCoder)),
        );
        let original = BeamRecord::KV(BeamKV {
            key: PrimitiveValue::String("key".to_string()),
            value: Box::new(BeamRecord::PRIMITIVE(PrimitiveValue::Bytes(vec![
                0x01, 0xfe, 0x7f, 0x00,
            ]))),
        });
        let mut value = WindowedValue {
            value: original.clone(),
            timestamp_millis: 0,
            windows: vec![BeamWindow::Global],
            pane: PaneInfo::no_firing(),
        };

        encode_structured_boundary_value(&logical_coder, &mut value).unwrap();
        decode_structured_boundary_value(&logical_coder, &mut value).unwrap();

        assert_eq!(value.value, original);
    }
}

#[cfg(test)]
mod input_ordering_tests {
    use super::*;

    fn value_at(timestamp_millis: i64) -> WindowedValue {
        WindowedValue {
            value: BeamRecord::PRIMITIVE(PrimitiveValue::Int64(timestamp_millis)),
            timestamp_millis,
            windows: vec![BeamWindow::Global],
            pane: PaneInfo::no_firing(),
        }
    }

    #[test]
    fn sorts_time_sorted_input_across_storage_order() {
        let mut values = vec![value_at(3), value_at(1), value_at(2)];

        sort_windowed_values_by_timestamp(&mut values);

        assert_eq!(
            values
                .iter()
                .map(|value| value.timestamp_millis)
                .collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
    }
}

#[cfg(test)]
mod timer_tests {
    use super::*;
    use crate::coders::primitives::StringUtf8Coder;
    use crate::engine::harness::data::{TimerChunk, TimersKey};
    use crate::engine::timer::TimerStore;
    use crate::store::record::BeamKV;
    use beam_model_rs::v1::TimerFamilySpec;
    use prost::Message;
    use tempfile::tempdir;

    fn coder_for_string_key() -> TimerCoder {
        TimerCoder::new(
            StandardBeamCoders::StringUtf8(StringUtf8Coder),
            WindowCoder::Global,
        )
    }

    /// The nested-encoded bytes a timer coder stores as a timer's `user_key`.
    fn encoded_string_key(s: &str) -> Vec<u8> {
        let mut buf = Vec::new();
        StandardBeamCoders::StringUtf8(StringUtf8Coder).encode(
            BeamRecord::PRIMITIVE(PrimitiveValue::String(s.to_string())),
            &mut buf,
        );
        buf
    }

    fn wire_timer(user_key: Vec<u8>, clear: bool, fire: i64, hold: i64) -> WireTimer {
        WireTimer {
            user_key,
            tag: String::new(),
            windows: vec![BeamWindow::Global],
            clear,
            fire_timestamp: fire,
            hold_timestamp: hold,
            pane: PaneInfo::no_firing(),
        }
    }

    fn timers_payload(
        transform_id: &str,
        timer_family_id: &str,
        bytes: Vec<u8>,
        is_last: bool,
    ) -> ElementStreamPayload {
        ElementStreamPayload::Timers(TimerChunk {
            key: TimersKey {
                instruction_id: "instr".to_string(),
                transform_id: transform_id.to_string(),
                timer_family_id: timer_family_id.to_string(),
            },
            timers: elements::Timers {
                instruction_id: "instr".to_string(),
                transform_id: transform_id.to_string(),
                timer_family_id: timer_family_id.to_string(),
                timers: bytes,
                is_last,
            },
        })
    }

    async fn make_timer_service() -> (tempfile::TempDir, Arc<TimerService>) {
        let dir = tempdir().expect("failed to create tempdir warehouse");
        let kv = crate::engine::kv::SlateKvStore::open(dir.path(), "timers")
            .await
            .expect("failed to open SlateDB timer store");
        let service = Arc::new(TimerService::new(TimerStore::with_store(Arc::new(kv))));
        (dir, service)
    }

    /// A coder id helper for the resolver test.
    fn coder(urn: &str, component_ids: Vec<&str>) -> Coder {
        Coder {
            spec: Some(FunctionSpec {
                urn: urn.to_string(),
                payload: Vec::new(),
            }),
            component_coder_ids: component_ids.into_iter().map(str::to_string).collect(),
        }
    }

    #[test]
    fn resolve_timer_family_reads_key_window_coders_and_domain() {
        let mut components = Components::default();

        let mut payload = ParDoPayload::default();
        payload.timer_family_specs.insert(
            "ts-flush".to_string(),
            TimerFamilySpec {
                time_domain: 2, // PROCESSING_TIME
                timer_family_coder_id: "timer_coder".to_string(),
            },
        );
        payload.timer_family_specs.insert(
            "ts-event".to_string(),
            TimerFamilySpec {
                time_domain: 1, // EVENT_TIME
                timer_family_coder_id: "timer_coder".to_string(),
            },
        );
        components.transforms.insert(
            "BufferAndFireOnTimer".to_string(),
            PTransform {
                unique_name: "BufferAndFireOnTimer".to_string(),
                spec: Some(FunctionSpec {
                    urn: beam_urns::PAR_DO_TRANSFORM.to_string(),
                    payload: payload.encode_to_vec(),
                }),
                ..Default::default()
            },
        );

        let mut coders: HashMap<String, Coder> = HashMap::new();
        coders.insert(
            "key_coder".to_string(),
            coder(beam_urns::STRING_UTF8_CODER, vec![]),
        );
        coders.insert(
            "window_coder".to_string(),
            coder(beam_urns::GLOBAL_WINDOW_CODER, vec![]),
        );
        coders.insert(
            "timer_coder".to_string(),
            coder(beam_urns::TIMER_CODER, vec!["key_coder", "window_coder"]),
        );

        let (coder, domain) =
            resolve_timer_family(&components, &coders, "BufferAndFireOnTimer", "ts-flush")
                .expect("timer family resolves");
        assert_eq!(domain, TimeDomain::ProcessingTime);

        // The resolved coder is a timer coder with a StringUtf8 key and the global
        // window: a wire timer round-trips through it.
        let key = encoded_string_key("alice");
        let mut bytes = Vec::new();
        coder.encode_into(&wire_timer(key.clone(), false, 1000, 999), &mut bytes);
        let mut buf: &[u8] = &bytes;
        let decoded = coder.decode(&mut buf).expect("decode with resolved coder");
        assert_eq!(decoded.user_key, key);
        assert_eq!(decoded.fire_timestamp, 1000);

        // The event-time family maps to the event-time domain.
        let (_, event_domain) =
            resolve_timer_family(&components, &coders, "BufferAndFireOnTimer", "ts-event")
                .expect("event-time family resolves");
        assert_eq!(event_domain, TimeDomain::EventTime);

        // Unknown transform or family is a miss (callers drop, not panic).
        assert!(resolve_timer_family(&components, &coders, "nope", "ts-flush").is_none());
        assert!(
            resolve_timer_family(&components, &coders, "BufferAndFireOnTimer", "nope").is_none()
        );
    }

    #[tokio::test]
    async fn drain_persists_a_set_timer() {
        let (_dir, service) = make_timer_service().await;
        let coder = coder_for_string_key();
        let key = encoded_string_key("alice");

        let mut set_bytes = Vec::new();
        coder.encode_into(&wire_timer(key.clone(), false, 1000, 999), &mut set_bytes);

        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        tx.send(timers_payload("t", "f", set_bytes, true)).unwrap();
        drop(tx);

        let decoded = drain_timer_elements(
            &coder,
            TimeDomain::ProcessingTime,
            "t",
            "f",
            service.as_ref(),
            Arc::new(Mutex::new(rx)),
        )
        .await;
        assert_eq!(decoded, 1);

        let entries = service.store().entries().await.unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].key.transform_id, "t");
        assert_eq!(entries[0].key.timer_family_id, "f");
        assert_eq!(entries[0].key.window, "global");
        assert_eq!(entries[0].key.user_key, key);
        assert_eq!(entries[0].domain, TimeDomain::ProcessingTime);
        assert_eq!(entries[0].fire_timestamp, 1000);
        assert_eq!(entries[0].hold_timestamp, 999);
    }

    #[tokio::test]
    async fn drain_clear_deletes_the_set_timer() {
        let (_dir, service) = make_timer_service().await;
        let coder = coder_for_string_key();
        let key = encoded_string_key("alice");

        let mut set_bytes = Vec::new();
        coder.encode_into(&wire_timer(key.clone(), false, 1000, 999), &mut set_bytes);
        let mut clear_bytes = Vec::new();
        coder.encode_into(&wire_timer(key.clone(), true, 0, 0), &mut clear_bytes);

        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        tx.send(timers_payload("t", "f", set_bytes, false)).unwrap();
        tx.send(timers_payload("t", "f", clear_bytes, true))
            .unwrap();
        drop(tx);

        let decoded = drain_timer_elements(
            &coder,
            TimeDomain::ProcessingTime,
            "t",
            "f",
            service.as_ref(),
            Arc::new(Mutex::new(rx)),
        )
        .await;
        assert_eq!(decoded, 2);
        assert!(
            service.store().entries().await.unwrap().is_empty(),
            "a cleared timer must not remain in the store"
        );
    }

    #[tokio::test]
    async fn drain_decodes_concatenated_timers_in_one_chunk() {
        let (_dir, service) = make_timer_service().await;
        let coder = coder_for_string_key();

        // Two set timers for different keys, concatenated into one chunk, exactly
        // as the SDK frames a batch of set timers.
        let mut bytes = Vec::new();
        coder.encode_into(
            &wire_timer(encoded_string_key("alice"), false, 10, 10),
            &mut bytes,
        );
        coder.encode_into(
            &wire_timer(encoded_string_key("bob"), false, 20, 20),
            &mut bytes,
        );

        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        tx.send(timers_payload("t", "f", bytes, true)).unwrap();
        drop(tx);

        let decoded = drain_timer_elements(
            &coder,
            TimeDomain::ProcessingTime,
            "t",
            "f",
            service.as_ref(),
            Arc::new(Mutex::new(rx)),
        )
        .await;
        assert_eq!(decoded, 2);

        let mut entries = service.store().entries().await.unwrap();
        entries.sort_by_key(|entry| entry.fire_timestamp);
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].key.user_key, encoded_string_key("alice"));
        assert_eq!(entries[0].fire_timestamp, 10);
        assert_eq!(entries[1].key.user_key, encoded_string_key("bob"));
        assert_eq!(entries[1].fire_timestamp, 20);
    }

    #[test]
    fn window_expiration_timer_uses_window_end_and_encoded_key() {
        let element = WindowedValue {
            value: BeamRecord::KV(BeamKV {
                key: PrimitiveValue::String("key".to_string()),
                value: Box::new(BeamRecord::PRIMITIVE(PrimitiveValue::String(
                    "value".to_string(),
                ))),
            }),
            timestamp_millis: 0,
            windows: vec![BeamWindow::Interval {
                start_millis: 0,
                end_millis: 10,
            }],
            pane: PaneInfo::no_firing(),
        };
        let coder = StandardBeamCoders::Kv(
            Box::new(StandardBeamCoders::StringUtf8(StringUtf8Coder)),
            Box::new(StandardBeamCoders::StringUtf8(StringUtf8Coder)),
        );

        let entries = window_expiration_timer_entries(
            &element,
            &coder,
            &[("pardo".to_string(), "onWindowExpiration0".to_string())],
        )
        .unwrap();

        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].key.transform_id, "pardo");
        assert_eq!(entries[0].key.timer_family_id, "onWindowExpiration0");
        assert_eq!(entries[0].key.window, "interval:0:10");
        assert_eq!(entries[0].key.user_key, encoded_string_key("key"));
        assert_eq!(entries[0].domain, TimeDomain::EventTime);
        assert_eq!(entries[0].fire_timestamp, 9);
        assert_eq!(entries[0].hold_timestamp, 9);
    }
}

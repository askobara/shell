use std::{cell::RefCell, collections::HashMap, rc::Rc};

use anyhow::Result;
use tokio::sync::mpsc::Sender;

use pipewire::{
    self, node::Node, proxy::{Listener, ProxyListener, ProxyT}, spa::{
        pod::Value, sys::{SPA_KEY_MEDIA_CLASS, SPA_PROP_channelVolumes, SPA_PROP_mute, SPA_PROP_volume},
    }, types::ObjectType,
};

struct Proxies {
    proxies_t: HashMap<u32, Box<dyn ProxyT>>,
    listeners: HashMap<u32, Vec<Box<dyn Listener>>>,
}

impl Proxies {
    fn new() -> Self {
        Self {
            proxies_t: HashMap::new(),
            listeners: HashMap::new(),
        }
    }

    fn add_proxy_t(&mut self, proxy_t: Box<dyn ProxyT>, listener: Box<dyn Listener>) {
        let proxy_id = {
            let proxy = proxy_t.upcast_ref();
            proxy.id()
        };

        self.proxies_t.insert(proxy_id, proxy_t);

        let v = self.listeners.entry(proxy_id).or_default();
        v.push(listener);
    }

    fn add_proxy_listener(&mut self, proxy_id: u32, listener: ProxyListener) {
        let v = self.listeners.entry(proxy_id).or_default();
        v.push(Box::new(listener));
    }

    fn remove(&mut self, proxy_id: u32) {
        self.proxies_t.remove(&proxy_id);
        self.listeners.remove(&proxy_id);
    }
}

/// Average a slice of per-channel linear amplitudes and apply the cubic
/// inverse (`cbrt`) to recover the user-volume in `[0, 1]`. Returns
/// `None` for an empty slice.
pub fn average_to_user_volume(channels: &[f32]) -> Option<f32> {
    if channels.is_empty() {
        return None;
    }
    let sum: f32 = channels.iter().filter(|v| v.is_finite() && **v > 0.0).sum();
    let n = channels
        .iter()
        .filter(|v| v.is_finite() && **v > 0.0)
        .count() as f32;
    if n == 0.0 {
        return Some(0.0);
    }
    let avg = sum / n;
    // cbrt is monotonic and well-defined for non-negative finite values;
    // we already filtered negatives, and a NaN/Inf upstream yields a
    // user-volume of 0.
    let cbrt = avg.max(0.0).cbrt();
    Some(cbrt.clamp(0.0, 1.0))
}

pub fn events(tx: Sender<crate::Command>) -> Result<()> {
    let main_loop = pipewire::main_loop::MainLoopRc::new(None)?;
    let context = pipewire::context::ContextRc::new(&main_loop, None)?;
    let core = context.connect_rc(None)?;

    let main_loop_weak = main_loop.downgrade();
    let _listener = core
        .add_listener_local()
        .done(|_id, _seq| {
            // TODO
        })
        .error(move |id, seq, res, message| {
            eprintln!("error id:{} seq:{} res:{}: {}", id, seq, res, message);

            if id == 0 {
                if let Some(main_loop) = main_loop_weak.upgrade() {
                    main_loop.quit();
                }
            }
        })
        .register();

    let registry = core.get_registry_rc()?;
    let registry_weak = registry.downgrade();

    // Proxies and their listeners need to stay alive so store them here
    let proxies = Rc::new(RefCell::new(Proxies::new()));

    let _registry_listener = registry
        .add_listener_local()
        .global(move |obj| {
            let tx = tx.clone();
            if let Some(registry) = registry_weak.upgrade() {
                let p: Option<(Box<dyn ProxyT>, Box<dyn Listener>)> = match obj.type_ {
                    ObjectType::Node => {

                        let Some(props) = obj.props else {
                            return;
                        };

                        if props.get("media.class") != Some("Audio/Sink") {
                            return;
                        }

                        let node: Node = registry.bind(obj).unwrap();
                        let obj_listener = node
                            .add_listener_local()
                            .param(move |_seq, _id, _index, _next, param| {
                                let Some(pod) = param else {
                                    return
                                };

                                if !pod.is_object() {
                                    return
                                }

                                let obj = pod.as_object().unwrap();

                                // https://crates.io/crates/tablero/0.11.1/code/src/volume.rs
                                let volume = obj
                                    .find_prop(pipewire::spa::utils::Id(SPA_PROP_channelVolumes))
                                    .and_then(|channel_volumes_pod| {
                                        // Deserialize the channel-volumes value into a `Value` enum so we
                                        // can pull the per-channel Float array out of whatever shape the
                                        // serializer chose.
                                        let value: Value =
                                            pipewire::spa::pod::deserialize::PodDeserializer::deserialize_any_from(
                                                channel_volumes_pod.value().as_bytes(),
                                            )
                                            .ok()
                                            .map(|(_, v)| v)?;
                                        // Compute the user-volume from the per-channel Float array (or a
                                        // single Float for mono sinks). The `Value` owns the data, so we
                                        // borrow into it; binding `value` to a name keeps it alive for the
                                        // duration of the borrow.
                                        match &value {
                                            Value::ValueArray(pipewire::spa::pod::ValueArray::Float(v)) => {
                                                average_to_user_volume(v)
                                            }
                                            Value::Float(v) => average_to_user_volume(&[*v])
                                            ,
                                            _ => None,
                                        }
                                    });

                                let muted = obj
                                    .find_prop(pipewire::spa::utils::Id(SPA_PROP_mute))
                                    .and_then(|mute_pod| mute_pod.value().get_bool().ok());

                                if volume.is_some() && muted.is_some() {
                                    let _ = tx.blocking_send(crate::Command::Volume {
                                        name: None,
                                        value: (volume.unwrap() * 100.0).floor().to_string() + "%",
                                        mute: muted.unwrap(),
                                    });
                                }
                            })
                            .register();

                        node.subscribe_params(&[pipewire::spa::param::ParamType::Props]);
                        node.enum_params(0, Some(pipewire::spa::param::ParamType::Props), 0, 1);

                        Some((Box::new(node), Box::new(obj_listener)))
                    },
                    _ => None,
                };

                if let Some((proxy_spe, listener_spe)) = p {
                    let proxy = proxy_spe.upcast_ref();
                    let proxy_id = proxy.id();
                    // Use a weak ref to prevent references cycle between Proxy and proxies:
                    // - ref on proxies in the closure, bound to the Proxy lifetime
                    // - proxies owning a ref on Proxy as well
                    let proxies_weak = Rc::downgrade(&proxies);

                    let listener = proxy
                        .add_listener_local()
                        .removed(move || {
                            if let Some(proxies) = proxies_weak.upgrade() {
                                proxies.borrow_mut().remove(proxy_id);
                            }
                        })
                        .register();

                    proxies.borrow_mut().add_proxy_t(proxy_spe, listener_spe);
                    proxies.borrow_mut().add_proxy_listener(proxy_id, listener);
                }
            }
        })
        .register();

    main_loop.run();

    Ok(())
}

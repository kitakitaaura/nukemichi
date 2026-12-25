//! host onion services from the page. each incoming connection goes to js as
//! a raw `{ readable, writable }` pair; `js/src/http-server.js` speaks http.

use std::sync::Arc;

use arti_client::TorClient as ArtiTorClient;
use futures::future::{abortable, AbortHandle};
use futures::StreamExt;
use tor_cell::relaycell::msg::{Connected, End, EndReason};
use tor_hscrypto::pk::{HsId, HsIdKey, HsIdKeypair};
use tor_hsservice::config::OnionServiceConfigBuilder;
use tor_hsservice::{handle_rend_requests, RunningOnionService, StreamRequest};
use tor_llcrypto::pk::ed25519;
use tor_proto::stream::IncomingStreamRequest;
use wasm_bindgen::prelude::*;

use crate::error::JsTorError;
use crate::runtime::WasmRuntime;

/// services this client has hosted. the keystore names keys by nickname, so
/// the position here is what makes a relaunch find its own key and state.
pub type Hosted = Vec<HsId>;

/// a running service. stops taking visitors, new and connected, when dropped.
pub struct Running {
    pub service: Arc<RunningOnionService>,
    accepting: AbortHandle,
}

impl Drop for Running {
    fn drop(&mut self) {
        // connected visitors keep their circuits after the service itself is
        // gone, and could go on opening streams on them.
        self.accepting.abort();
    }
}

fn err(message: String) -> JsValue {
    JsTorError::new("HOST", "host", message, false).into_js_value()
}

/// host the service whose identity comes from `seed` (an ed25519 secret key).
/// connections to `port` are passed to `on_stream`; other ports are refused.
pub fn launch(
    client: &ArtiTorClient<WasmRuntime>,
    hosted: &mut Hosted,
    seed: &[u8; 32],
    port: u16,
    on_stream: js_sys::Function,
) -> Result<Running, JsValue> {
    let keypair = ed25519::ExpandedKeypair::from(&ed25519::Keypair::from_bytes(seed));
    let keypair = HsIdKeypair::from(keypair);
    let id = HsIdKey::from(&keypair).id();

    let known = hosted.iter().position(|h| *h == id);
    let index = known.unwrap_or(hosted.len());
    let config = OnionServiceConfigBuilder::default()
        .nickname(format!("site{index}").parse().map_err(|e| err(format!("bad nickname: {e}")))?)
        .build()
        .map_err(|e| err(format!("bad onion service config: {e}")))?;

    let launch_err = |e: arti_client::Error| err(format!("could not launch onion service: {e:?}"));
    let service = if known.is_some() {
        // the key is in the keystore already; inserting it again would fail.
        client.launch_onion_service(config).map_err(launch_err)?.map(|(s, r)| (s, r.boxed_local()))
    } else {
        hosted.push(id);
        client
            .launch_onion_service_with_hsid(config, keypair)
            .map_err(launch_err)?
            .map(|(s, r)| (s, r.boxed_local()))
    };
    let (service, rend_requests) = service.ok_or_else(|| err("onion service is disabled".to_string()))?;

    let (accept_loop, accepting) = abortable(async move {
        let mut requests = Box::pin(handle_rend_requests(rend_requests));
        while let Some(request) = requests.next().await {
            let on_stream = on_stream.clone();
            wasm_bindgen_futures::spawn_local(async move {
                if let Err(e) = accept(request, port, &on_stream).await {
                    tracing::debug!("onion service connection failed: {e:?}");
                }
            });
        }
    });
    wasm_bindgen_futures::spawn_local(async move {
        let _ = accept_loop.await;
    });
    Ok(Running { service, accepting })
}

/// accept one connection and hand it to js.
async fn accept(request: StreamRequest, port: u16, on_stream: &js_sys::Function) -> Result<(), JsValue> {
    let wanted = matches!(request.request(), IncomingStreamRequest::Begin(b) if b.port() == port);
    if !wanted {
        let end = End::new_with_reason(EndReason::DONE);
        return request.reject(end).await.map_err(|e| err(e.to_string()));
    }
    let stream = request
        .accept(Connected::new_empty())
        .await
        .map_err(|e| err(e.to_string()))?;
    on_stream.call1(&JsValue::NULL, &crate::tcp::to_js_pair(stream)?)?;
    Ok(())
}

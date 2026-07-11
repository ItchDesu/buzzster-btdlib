// src/ffi.rs — BTDLib C FFI bindings interface (JNI, JNA, iOS, FFI compatible).

use prost::Message;
use std::ffi::c_void;
use std::slice;
use std::time::Duration;

use crate::client::BtClient;
use crate::proto::{ClientRequest, ClientResponse};

/// A pointer to the client handle managed by BTDLib.
pub type BtClientHandle = *mut BtClient;

/// Callback used to notify FFI consumers of asynchronous responses or updates.
/// Takes a pointer to the serialized ClientResponse/ClientUpdate protobuf bytes and the size.
///
/// Ownership of the buffer is transferred to the callee: the receiver MUST free it
/// with `btdlib_buffer_free(payload, len)` once processed. This allows async FFI
/// bridges (e.g. Dart `NativeCallable.listener`) that consume the pointer after
/// the native call has returned.
pub type BtdCallback = extern "C" fn(payload: *const u8, len: usize, user_data: *mut c_void);

/// Heap-allocates `bytes` and hands ownership to `callback`.
fn emit_to_callback(callback: BtdCallback, user_data: *mut c_void, bytes: Vec<u8>) {
    let len = bytes.len();
    let ptr = Box::into_raw(bytes.into_boxed_slice()) as *mut u8;
    callback(ptr, len, user_data);
}

/// Creates and initializes a client instance from serialized `ClientOptions` protobuf.
///
/// # Safety
/// The caller must ensure that `options_ptr` points to a valid byte slice of size `options_len`.
#[no_mangle]
pub unsafe extern "C" fn btdlib_client_create(
    options_ptr: *const u8,
    options_len: usize,
) -> BtClientHandle {
    if options_ptr.is_null() || options_len == 0 {
        return std::ptr::null_mut();
    }

    let bytes = slice::from_raw_parts(options_ptr, options_len);
    let proto_opts = match crate::proto::ClientOptions::decode(bytes) {
        Ok(o) => o,
        Err(_) => return std::ptr::null_mut(),
    };

    let opts = crate::options::BtdOptions::from(&proto_opts);
    
    match BtClient::new(opts, None) {
        Ok(client) => Box::into_raw(Box::new(client)),
        Err(_) => std::ptr::null_mut(),
    }
}

/// Starts the client runtime loop.
///
/// # Safety
/// The caller must ensure `client` is a valid client handle.
#[no_mangle]
pub unsafe extern "C" fn btdlib_client_start(client: BtClientHandle) -> i32 {
    if client.is_null() {
        return -1;
    }
    let client_ref = &*client;
    
    // Extract the runtime handle to execute start()
    let handle = {
        let guard = client_ref.inner.rt.lock().unwrap();
        match guard.as_ref() {
            Some(rt) => rt.handle().clone(),
            None => return -4,
        }
    };
    
    let res = handle.block_on(async { client_ref.start().await });
    if res.is_ok() { 0 } else { -2 }
}

/// Invokes an asynchronous request. Results are returned via the supplied callback.
///
/// # Safety
/// The caller must ensure `client` is a valid handle, and `req_ptr` is a valid slice.
#[no_mangle]
pub unsafe extern "C" fn btdlib_client_invoke(
    client: BtClientHandle,
    req_ptr: *const u8,
    req_len: usize,
    callback: BtdCallback,
    user_data: *mut c_void,
) {
    if client.is_null() || req_ptr.is_null() || req_len == 0 {
        return;
    }

    let bytes = slice::from_raw_parts(req_ptr, req_len);

    let request = match ClientRequest::decode(bytes) {
        Ok(r) => r,
        Err(_) => {
            let err_resp = ClientResponse {
                request_id: 0,
                success: false,
                error_message: "FFI: failed to decode ClientRequest".into(),
                payload: None,
            };
            emit_to_callback(callback, user_data, err_resp.encode_to_vec());
            return;
        }
    };

    let client_clone = (*client).clone();
    let client_clone_for_spawn = client_clone.clone();
    let user_data_usize = user_data as usize;

    // Extract the runtime handle
    let handle = {
        let guard = client_clone.inner.rt.lock().unwrap();
        match guard.as_ref() {
            Some(rt) => rt.handle().clone(),
            None => {
                let err_resp = ClientResponse {
                    request_id: request.request_id,
                    success: false,
                    error_message: "FFI: client runtime is not running".into(),
                    payload: None,
                };
                emit_to_callback(callback, user_data, err_resp.encode_to_vec());
                return;
            }
        }
    };

    // Spawn request processing on the client's persisted runtime thread pool
    handle.spawn(async move {
        let req_id = request.request_id;
        let res = client_clone_for_spawn.invoke(request).await;
        let response = match res {
            Ok(r) => r,
            Err(e) => ClientResponse {
                request_id: req_id,
                success: false,
                error_message: format!("FFI invoke error: {:?}", e),
                payload: None,
            },
        };

        let udata = user_data_usize as *mut c_void;
        emit_to_callback(callback, udata, response.encode_to_vec());
    });
}

/// Synchronously blocks to receive the next serialized ClientUpdate event.
/// Returns a pointer to a serialized Protobuf buffer allocated on the heap.
/// The caller must free the returned buffer using `btdlib_buffer_free`.
///
/// # Safety
/// The caller must ensure `client` is a valid handle and `out_len` points to a valid usize.
#[no_mangle]
pub unsafe extern "C" fn btdlib_client_receive(
    client: BtClientHandle,
    timeout_ms: u32,
    out_len: *mut usize,
) -> *mut u8 {
    if client.is_null() || out_len.is_null() {
        return std::ptr::null_mut();
    }
    
    let client_ref = &*client;
    
    // Acquire lock to prevent concurrent polling races
    let mut rx = match client_ref.inner.update_rx.try_lock() {
        Ok(g) => g,
        Err(_) => return std::ptr::null_mut(),
    };

    // Extract the runtime handle
    let handle = {
        let guard = client_ref.inner.rt.lock().unwrap();
        match guard.as_ref() {
            Some(rt) => rt.handle().clone(),
            None => return std::ptr::null_mut(),
        }
    };

    // Execute polling on the client's runtime thread pool
    let update = handle.block_on(async {
        if timeout_ms == 0 {
            rx.recv().await.ok()
        } else {
            tokio::time::timeout(Duration::from_millis(timeout_ms as u64), rx.recv())
                .await
                .ok()
                .and_then(|r| r.ok())
        }
    });

    if let Some(upd) = update {
        let bytes = upd.encode_to_vec();
        *out_len = bytes.len();
        Box::into_raw(bytes.into_boxed_slice()) as *mut u8
    } else {
        std::ptr::null_mut()
    }
}

/// Safely deallocates a heap buffer allocated by `btdlib_client_receive`.
///
/// # Safety
/// The buffer pointer must be a valid heap pointer allocated by BTDLib.
#[no_mangle]
pub unsafe extern "C" fn btdlib_buffer_free(ptr: *mut u8, len: usize) {
    if !ptr.is_null() && len > 0 {
        let _ = Box::from_raw(slice::from_raw_parts_mut(ptr, len));
    }
}

/// Closes the connection and releases all resources associated with the client.
///
/// # Safety
/// The client pointer is freed by this call. Do not use the pointer after calling this.
#[no_mangle]
pub unsafe extern "C" fn btdlib_client_destroy(client: BtClientHandle) {
    if !client.is_null() {
        let boxed = Box::from_raw(client);
        
        // Extract the runtime handle to run shutdown()
        let handle = {
            let guard = boxed.inner.rt.lock().unwrap();
            match guard.as_ref() {
                Some(rt) => Some(rt.handle().clone()),
                None => None,
            }
        };

        if let Some(h) = handle {
            let _ = h.block_on(async { boxed.shutdown().await });
        }
    }
}

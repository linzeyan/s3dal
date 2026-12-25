mod common;

use std::future::poll_fn;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use aws_sdk_s3::Client;
use aws_sdk_s3::config::http::HttpResponse;
use aws_sdk_s3::error::{ProvideErrorMetadata, SdkError};
use aws_sdk_s3::operation::RequestId;
use aws_sdk_s3::presigning::{PresignedRequest, PresigningConfig};
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{CompletedMultipartUpload, CompletedPart};
use aws_smithy_http_client::tls::rustls_provider::CryptoMode;
use aws_smithy_http_client::tls::{Provider, TlsContext, TrustStore};
use bytes::Bytes;
use common::{ACCESS_KEY, Backend, SECRET_KEY, TestServer, client, client_config, raw_request};
use h2::client::SendRequest;
use hyper::{Request, Version};
use opendal::ErrorKind;
use opendal::options::WriteOptions;
use s3dal::config::{Cli, KeyPair};
use s3dal::live::Live;
use s3dal::{Profile, Settings, server};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tokio_rustls::rustls::crypto::aws_lc_rs;
use tokio_rustls::rustls::pki_types::{CertificateDer, ServerName};
use tokio_rustls::rustls::{ClientConfig, RootCertStore};
use tokio_rustls::{TlsAcceptor, TlsConnector};

#[tokio::test]
async fn requests_signed_with_a_wrong_secret_are_rejected() {
    // There is no anonymous mode; a request that fails SigV4 must never reach the backend.
    let server = TestServer::start().await;
    let intruder = client(&server.endpoint, ACCESS_KEY, "wrong-secret");
    let err = intruder.list_buckets().send().await.unwrap_err();
    assert_eq!(err.code(), Some("SignatureDoesNotMatch"), "{err:?}");
}

#[tokio::test]
async fn requests_with_an_unknown_access_key_are_rejected() {
    let server = TestServer::start().await;
    let stranger = client(&server.endpoint, "unknown-access", "whatever");
    let err = stranger.list_buckets().send().await.unwrap_err();
    assert_eq!(err.code(), Some("InvalidAccessKeyId"), "{err:?}");
}

#[tokio::test]
async fn unsigned_requests_are_rejected() {
    // s3dal replaces s3s's default access check; the replacement must still refuse a request
    // that carries no signature at all.
    let server = TestServer::start().await;
    server.create_bucket_dir("bkt").await;
    server.plant("bkt", "k", b"secret").await;
    for (method, path) in [("GET", "/"), ("GET", "/bkt?list-type=2"), ("GET", "/bkt/k")] {
        let (status, body) = raw_request(&server.endpoint, method, path, &[], b"").await;
        assert_eq!(status, 403, "{method} {path}");
        let body = String::from_utf8_lossy(&body);
        assert!(body.contains("<Code>AccessDenied</Code>"), "{body}");
    }
    let (status, _) = raw_request(&server.endpoint, "PUT", "/bkt/new", &[], b"data").await;
    assert_eq!(status, 403);
    assert!(!server.exists("bkt/new").await);
}

#[tokio::test]
async fn a_public_bucket_opens_downloads_and_nothing_else() {
    // Making a bucket public is for links that need no key, to images on a web page, say. A
    // listing would hand out every key in it, and a write would let anyone fill the disk, so
    // those, other buckets, and an object's ACL and tags stay behind a signature.
    let server = TestServer::start().await;
    server.create_bucket_dir("site").await;
    server.create_bucket_dir("private").await;
    server.plant("site", "logo.png", b"png").await;
    server.plant("private", "k", b"secret").await;
    server.dal.set_bucket_public("site", true).await.unwrap();

    let (status, body) = raw_request(&server.endpoint, "GET", "/site/logo.png", &[], b"").await;
    assert_eq!((status, body.as_slice()), (200, &b"png"[..]));
    let (status, _) = raw_request(&server.endpoint, "HEAD", "/site/logo.png", &[], b"").await;
    assert_eq!(status, 200);
    let (status, _) = raw_request(&server.endpoint, "GET", "/site/missing", &[], b"").await;
    assert_eq!(status, 404);
    for (method, path) in [
        ("GET", "/"),
        ("GET", "/site?list-type=2"),
        ("GET", "/site"),
        ("GET", "/site/logo.png?acl"),
        ("GET", "/site/logo.png?tagging"),
        ("DELETE", "/site/logo.png"),
        ("GET", "/private/k"),
    ] {
        let (status, _) = raw_request(&server.endpoint, method, path, &[], b"").await;
        assert_eq!(status, 403, "{method} {path}");
    }
    let (status, _) = raw_request(&server.endpoint, "PUT", "/site/new", &[], b"data").await;
    assert_eq!(status, 403);
    assert!(!server.exists("site/new").await);
    assert!(server.exists("site/logo.png").await);

    // Made private again, it closes at once on the instance that made it so.
    server.dal.set_bucket_public("site", false).await.unwrap();
    let (status, _) = raw_request(&server.endpoint, "GET", "/site/logo.png", &[], b"").await;
    assert_eq!(status, 403);
}

#[tokio::test]
async fn a_bucket_made_public_on_one_instance_opens_on_another_within_seconds() {
    // Several instances may share a backend behind a load balancer; a public link must work
    // whichever of them answers, without a restart or a config edit on each.
    let a = TestServer::start().await;
    let b = TestServer::start_on(Backend::sharing(&a), Settings::default()).await;
    a.create_bucket_dir("site").await;
    a.plant("site", "logo.png", b"png").await;
    // `b` looks first, and remembers the bucket as private.
    let (status, _) = raw_request(&b.endpoint, "GET", "/site/logo.png", &[], b"").await;
    assert_eq!(status, 403);

    a.dal.set_bucket_public("site", true).await.unwrap();
    let changed = std::time::Instant::now();
    let opened = loop {
        let (status, body) = raw_request(&b.endpoint, "GET", "/site/logo.png", &[], b"").await;
        if status == 200 {
            assert_eq!(body, b"png");
            break changed.elapsed();
        }
        assert_eq!(status, 403);
        assert!(
            changed.elapsed() < Duration::from_secs(10),
            "still private on the other instance"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    // The cache window, 5 s, and the time a request takes.
    assert!(opened < Duration::from_secs(7), "{opened:?}");

    // Deleting the bucket takes its state along: one created again under the name is private.
    b.client
        .delete_object()
        .bucket("site")
        .key("logo.png")
        .send()
        .await
        .unwrap();
    b.client
        .delete_bucket()
        .bucket("site")
        .send()
        .await
        .unwrap();
    b.client
        .create_bucket()
        .bucket("site")
        .send()
        .await
        .unwrap();
    b.plant("site", "logo.png", b"png").await;
    let (status, _) = raw_request(&b.endpoint, "GET", "/site/logo.png", &[], b"").await;
    assert_eq!(status, 403);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_instances_changing_one_bucket_keep_both_changes() {
    // The bucket's settings share one file. Instance `a` reads it to make the bucket public,
    // and `b` enables versioning before `a` writes it back. Written as `a` read it, the file
    // would lose `b`'s change; `a` must notice and apply its change again on top. On fs, where
    // one process serves the root, `b` instead waits until `a` is done.
    let base = TestServer::start().await;
    let b = TestServer::start_on(Backend::sharing(&base), Settings::default()).await;
    base.create_bucket_dir("site").await;

    type Change = JoinHandle<Result<(), String>>;
    let landed: Arc<Mutex<Option<Change>>> = Arc::default();
    let hook = {
        let (client, landed) = (b.client.clone(), landed.clone());
        let runtime = tokio::runtime::Handle::current();
        move || {
            let (done, wait) = std::sync::mpsc::channel();
            let task = runtime.spawn(async move {
                let result = client
                    .put_bucket_versioning()
                    .bucket("site")
                    .versioning_configuration(
                        aws_sdk_s3::types::VersioningConfiguration::builder()
                            .status(aws_sdk_s3::types::BucketVersioningStatus::Enabled)
                            .build(),
                    )
                    .send()
                    .await
                    .map(drop)
                    .map_err(|e| format!("{e:?}"));
                let _ = done.send(());
                result
            });
            // Long enough for `b`'s write to land where nothing holds it back.
            let _ = wait.recv_timeout(Duration::from_secs(2));
            *landed.lock().unwrap() = Some(task);
        }
    };
    let mut backend = Backend::sharing(&base);
    backend.op = backend.op.layer(interleave::BeforeWrite::new(
        ".s3dal/buckets/site.json",
        hook,
    ));
    let a = TestServer::start_on(backend, Settings::default()).await;

    a.dal.set_bucket_public("site", true).await.unwrap();
    let b_change = landed.lock().unwrap().take().expect("`b` changed the file");
    b_change.await.unwrap().unwrap();

    // A third instance has nothing cached: it reads what the backend holds.
    let c = TestServer::start_on(Backend::sharing(&base), Settings::default()).await;
    assert!(c.dal.bucket_public("site").await.unwrap());
    let versioning = c
        .client
        .get_bucket_versioning()
        .bucket("site")
        .send()
        .await
        .unwrap();
    assert_eq!(
        versioning.status(),
        Some(&aws_sdk_s3::types::BucketVersioningStatus::Enabled)
    );
}

/// An OpenDAL layer that runs a hook, once, right before the first write to one path reaches
/// the backend: what another instance does between this one's read of a file and its write.
mod interleave {
    use std::fmt;
    use std::sync::{Arc, Mutex};

    use opendal::raw::*;
    use opendal::{Capability, OperationContext, Result};

    type Hook = Box<dyn FnOnce() + Send>;

    #[derive(Clone)]
    pub struct BeforeWrite {
        path: String,
        hook: Arc<Mutex<Option<Hook>>>,
    }

    impl BeforeWrite {
        pub fn new(path: &str, hook: impl FnOnce() + Send + 'static) -> Self {
            Self {
                path: path.to_owned(),
                hook: Arc::new(Mutex::new(Some(Box::new(hook)))),
            }
        }
    }

    impl fmt::Debug for BeforeWrite {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("BeforeWrite")
                .field("path", &self.path)
                .finish()
        }
    }

    impl Layer for BeforeWrite {
        fn apply_service(&self, inner: Servicer) -> Servicer {
            Arc::new(BeforeWriteService {
                inner,
                layer: self.clone(),
            })
        }
    }

    #[derive(Debug)]
    struct BeforeWriteService {
        inner: Servicer,
        layer: BeforeWrite,
    }

    impl Service for BeforeWriteService {
        type Reader = oio::Reader;
        type Writer = oio::Writer;
        type Lister = oio::Lister;
        type Deleter = oio::Deleter;
        type Copier = oio::Copier;
        type Composer = oio::Composer;

        fn info(&self) -> ServiceInfo {
            self.inner.info()
        }

        fn capability(&self) -> Capability {
            self.inner.capability()
        }

        async fn create_dir(
            &self,
            ctx: &OperationContext,
            path: &str,
            args: OpCreateDir,
        ) -> Result<RpCreateDir> {
            self.inner.create_dir(ctx, path, args).await
        }

        async fn stat(&self, ctx: &OperationContext, path: &str, args: OpStat) -> Result<RpStat> {
            self.inner.stat(ctx, path, args).await
        }

        fn read(&self, ctx: &OperationContext, path: &str, args: OpRead) -> Result<oio::Reader> {
            self.inner.read(ctx, path, args)
        }

        fn write(&self, ctx: &OperationContext, path: &str, args: OpWrite) -> Result<oio::Writer> {
            if path == self.layer.path {
                let hook = self.layer.hook.lock().unwrap().take();
                if let Some(hook) = hook {
                    hook();
                }
            }
            self.inner.write(ctx, path, args)
        }

        fn delete(&self, ctx: &OperationContext) -> Result<oio::Deleter> {
            self.inner.delete(ctx)
        }

        fn list(&self, ctx: &OperationContext, path: &str, args: OpList) -> Result<oio::Lister> {
            self.inner.list(ctx, path, args)
        }

        fn copy(
            &self,
            ctx: &OperationContext,
            from: &str,
            to: &str,
            args: OpCopy,
        ) -> Result<oio::Copier> {
            self.inner.copy(ctx, from, to, args)
        }

        async fn rename(
            &self,
            ctx: &OperationContext,
            from: &str,
            to: &str,
            args: OpRename,
        ) -> Result<RpRename> {
            self.inner.rename(ctx, from, to, args).await
        }

        async fn presign(
            &self,
            ctx: &OperationContext,
            path: &str,
            args: OpPresign,
        ) -> Result<RpPresign> {
            self.inner.presign(ctx, path, args).await
        }
    }
}

#[tokio::test]
async fn the_health_check_answers_without_a_signature_and_never_shadows_a_signed_request() {
    // Container runtimes and load balancers probe without credentials, and a probe that got 403
    // or 501 could not tell a healthy server from a broken one. Yet a signed request for the same
    // path is an S3 request (virtual-hosted style it names the key `_s3dal/health`) and must
    // reach s3s.
    let server = TestServer::start().await;
    for method in ["GET", "HEAD"] {
        let (status, body) =
            raw_request(&server.endpoint, method, server::HEALTH_PATH, &[], b"").await;
        assert_eq!(status, 200, "{method}");
        assert!(body.is_empty(), "{method}");
    }
    let (status, _) = raw_request(&server.endpoint, "PUT", server::HEALTH_PATH, &[], b"").await;
    assert_ne!(status, 200);
    let (status, body) = common::signed_request(
        &server.endpoint,
        "GET",
        server::HEALTH_PATH,
        "",
        &[],
        "UNSIGNED-PAYLOAD",
        b"",
    )
    .await;
    assert_ne!(status, 200, "{}", String::from_utf8_lossy(&body));

    server::check_health(&server.endpoint).await.unwrap();
}

#[tokio::test]
async fn check_health_fails_when_nothing_answers() {
    // A health check that passed for a stopped server would keep traffic flowing to it.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    assert!(
        server::check_health(&format!("http://{addr}"))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn check_health_speaks_tls_to_an_https_server_without_trusting_its_certificate() {
    // The certificate a container serves is for its public name, not for the loopback address
    // its own health check connects to.
    let cert = TestCert::new();
    let server = start_https(&cert).await;
    server::check_health(&server.endpoint).await.unwrap();
}

/// Sends a presigned request as a browser or `curl` would: only the URL and the headers the
/// signature covers, no SDK.
async fn send_presigned(
    server: &TestServer,
    presigned: &PresignedRequest,
    path_and_query: Option<&str>,
    body: &[u8],
) -> (u16, Vec<u8>) {
    let signed = presigned.uri().strip_prefix(&server.endpoint).unwrap();
    let headers: Vec<(&str, &str)> = presigned.headers().collect();
    raw_request(
        &server.endpoint,
        presigned.method(),
        path_and_query.unwrap_or(signed),
        &headers,
        body,
    )
    .await
}

fn presign_for(secs: u64) -> PresigningConfig {
    PresigningConfig::expires_in(Duration::from_secs(secs)).unwrap()
}

#[tokio::test]
async fn presigned_urls_download_and_upload_without_credentials() {
    // Presigned URLs are how apps hand a browser one download or upload without sharing keys.
    let server = TestServer::start().await;
    server.create_bucket_dir("bkt").await;
    server.plant("bkt", "report.csv", b"a,b\n1,2\n").await;

    let get = server
        .client
        .get_object()
        .bucket("bkt")
        .key("report.csv")
        .presigned(presign_for(300))
        .await
        .unwrap();
    let (status, body) = send_presigned(&server, &get, None, b"").await;
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
    assert_eq!(body, b"a,b\n1,2\n");

    let put = server
        .client
        .put_object()
        .bucket("bkt")
        .key("upload.bin")
        .presigned(presign_for(300))
        .await
        .unwrap();
    let (status, body) = send_presigned(&server, &put, None, b"from a browser").await;
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
    let got = server
        .client
        .get_object()
        .bucket("bkt")
        .key("upload.bin")
        .send()
        .await
        .unwrap();
    assert_eq!(
        got.e_tag(),
        Some(format!("\"{}\"", s3dal::meta::md5_hex(b"from a browser")).as_str())
    );
    assert_eq!(
        &got.body.collect().await.unwrap().into_bytes()[..],
        b"from a browser"
    );
}

#[tokio::test]
async fn presigned_urls_grant_only_what_was_signed_and_only_until_they_expire() {
    // A presigned URL is a bearer credential; changing what it names or using it late must not
    // reach the object.
    let server = TestServer::start().await;
    server.create_bucket_dir("bkt").await;
    server.plant("bkt", "public", b"shared").await;
    server.plant("bkt", "private", b"not shared").await;

    let get = server
        .client
        .get_object()
        .bucket("bkt")
        .key("public")
        .presigned(presign_for(300))
        .await
        .unwrap();
    let signed = get.uri().strip_prefix(&server.endpoint).unwrap();
    let other_key = signed.replacen("/bkt/public", "/bkt/private", 1);
    let (status, body) = send_presigned(&server, &get, Some(&other_key), b"").await;
    assert_eq!(status, 403);
    let body = String::from_utf8_lossy(&body);
    assert!(
        body.contains("<Code>SignatureDoesNotMatch</Code>"),
        "{body}"
    );

    let expired = PresigningConfig::builder()
        .start_time(SystemTime::now() - Duration::from_secs(3600))
        .expires_in(Duration::from_secs(60))
        .build()
        .unwrap();
    let late = server
        .client
        .get_object()
        .bucket("bkt")
        .key("public")
        .presigned(expired)
        .await
        .unwrap();
    let (status, body) = send_presigned(&server, &late, None, b"").await;
    assert_eq!(status, 403);
    let body = String::from_utf8_lossy(&body);
    assert!(body.contains("<Code>AccessDenied</Code>"), "{body}");
}

#[tokio::test]
async fn expected_bucket_owner_checks_are_not_implemented() {
    // The header guards against acting on a bucket another account owns. Buckets here have no
    // owning account id, so the check cannot be made, and ignoring it would act anyway. It is
    // refused for every operation, before any of them runs.
    let server = TestServer::start().await;
    server.create_bucket_dir("bkt").await;
    let owner = "123456789012";
    let list = server
        .client
        .list_objects_v2()
        .bucket("bkt")
        .expected_bucket_owner(owner)
        .send()
        .await
        .unwrap_err();
    assert_eq!(list.code(), Some("NotImplemented"), "{list:?}");
    let put = server
        .client
        .put_object()
        .bucket("bkt")
        .key("k")
        .expected_bucket_owner(owner)
        .body(ByteStream::from_static(b"x"))
        .send()
        .await
        .unwrap_err();
    assert_eq!(put.code(), Some("NotImplemented"), "{put:?}");
    assert!(!server.exists("bkt/k").await);
    let delete = server
        .client
        .delete_bucket()
        .bucket("bkt")
        .expected_bucket_owner(owner)
        .send()
        .await
        .unwrap_err();
    assert_eq!(delete.code(), Some("NotImplemented"), "{delete:?}");
    assert!(server.exists("bkt/").await);
}

#[tokio::test]
async fn each_backend_is_probed_to_the_profile_it_is_known_to_have() {
    // Tests that differ by backend take their expectations from the probed profile, so a probe
    // that misjudged a backend would pass them while serving other ETags, listings or
    // directories than intended. Pinning the profile per scheme catches that.
    let server = TestServer::start().await;
    let scheme = std::env::var("S3DAL_TEST_BACKEND").unwrap_or_else(|_| "fs".to_owned());
    let gateway = Profile {
        native_etag: false,
        native_content_type: false,
        native_cache_control: false,
        native_content_disposition: false,
        native_content_encoding: false,
        encoded_metadata_names: false,
        ordered_list: false,
        real_dirs: true,
        conditional_writes: false,
    };
    let expected = match scheme.as_str() {
        "fs" => gateway,
        "s3" => Profile {
            native_etag: true,
            native_content_type: true,
            native_cache_control: true,
            native_content_disposition: true,
            native_content_encoding: true,
            encoded_metadata_names: false,
            ordered_list: true,
            real_dirs: false,
            conditional_writes: true,
        },
        // Azure's ETag is an opaque version tag, OpenDAL sets neither its Content-Disposition
        // nor its Content-Encoding, its metadata names must be C# identifiers, and OpenDAL
        // cannot list it after a key.
        "azblob" => Profile {
            native_etag: false,
            native_content_type: true,
            native_cache_control: true,
            native_content_disposition: false,
            native_content_encoding: false,
            encoded_metadata_names: true,
            ordered_list: false,
            real_dirs: false,
            conditional_writes: true,
        },
        // GCS's ETag is opaque too (fake-gcs-server's is a base64 MD5), and OpenDAL cannot set
        // its Content-Disposition. GCS serves gzip content decompressed even to a ranged read,
        // so it probes to a gateway Content-Encoding; fake-gcs-server serves a ranged read as
        // stored, so here it is native.
        "gcs" => Profile {
            native_etag: false,
            native_content_type: true,
            native_cache_control: true,
            native_content_disposition: false,
            native_content_encoding: true,
            encoded_metadata_names: false,
            ordered_list: true,
            real_dirs: false,
            conditional_writes: true,
        },
        other => panic!("no known profile for {other}; add the one it should have"),
    };
    assert_eq!(server.profile, expected);
}

#[tokio::test]
async fn a_backend_trusted_with_write_conditions_checks_them_on_multipart_writes_too() {
    // The probe measures conditions on writes of one request. A write past one chunk reaches
    // the backend as a multipart upload, whose completion must check them as well: otherwise a
    // large conditional PUT would hold only inside one s3dal process.
    let backend = Backend::from_env().await;
    let op = &backend.op;
    op.write("k", b"old".to_vec()).await.unwrap();
    let old = op.stat("k").await.unwrap();
    op.write("k", b"new".to_vec()).await.unwrap();
    let chunk = 5 * 1024 * 1024;
    let write_large = |opts: WriteOptions| async move {
        let opts = WriteOptions {
            chunk: Some(chunk),
            ..opts
        };
        let mut w = op.writer_options("k", opts).await?;
        w.write(vec![7u8; chunk + 1]).await?;
        w.close().await
    };

    let create = write_large(WriteOptions {
        if_not_exists: true,
        ..Default::default()
    })
    .await;
    assert_eq!(
        create.map(|_| ()).unwrap_err().kind(),
        ErrorKind::ConditionNotMatch
    );
    // fs cannot check a version at all, and s3dal does not ask it to.
    if backend.profile.conditional_writes {
        let replace = write_large(WriteOptions {
            if_not_changed: Some(old),
            ..Default::default()
        })
        .await;
        assert_eq!(
            replace.map(|_| ()).unwrap_err().kind(),
            ErrorKind::ConditionNotMatch
        );
    }
    assert_eq!(op.read("k").await.unwrap().to_vec(), b"new");
}

fn pair(access_key: &str, secret_key: &str) -> KeyPair {
    KeyPair::new(access_key, secret_key)
}

#[tokio::test]
async fn a_key_pair_with_limits_reaches_only_its_buckets_and_folders() {
    // A pair handed to one team or job must not read, list or change what lies outside the
    // folders it was given, by any of the paths S3 offers: a listing of the parent, a batch
    // delete, a copy that reads another folder, or bucket management.
    let mut viewer = pair("viewer", "viewer-secret");
    viewer.allow = Some(vec!["photos/2024".into()]);
    viewer.access = s3dal::access::Access::ReadOnly;
    let mut writer = pair("writer", "writer-secret");
    writer.allow = Some(vec!["logs".into()]);
    let keys = [pair("admin", "admin-secret"), viewer, writer];
    let server =
        TestServer::start_serving(Backend::from_env().await, Settings::default(), &keys, None)
            .await;
    let admin = client(&server.endpoint, "admin", "admin-secret");
    let viewer = client(&server.endpoint, "viewer", "viewer-secret");
    let writer = client(&server.endpoint, "writer", "writer-secret");
    for bucket in ["photos", "logs", "other"] {
        admin.create_bucket().bucket(bucket).send().await.unwrap();
    }
    for key in ["2024/a.jpg", "2023/b.jpg", "2024-old/c.jpg"] {
        let body = ByteStream::from_static(b"x");
        admin
            .put_object()
            .bucket("photos")
            .key(key)
            .body(body)
            .send()
            .await
            .unwrap();
    }
    let denied = |r: Result<(), Option<String>>, what: &str| {
        assert_eq!(r.unwrap_err().as_deref(), Some("AccessDenied"), "{what}");
    };
    let code = |e: &dyn ProvideErrorMetadata| e.code().map(str::to_owned);

    // The listing of buckets names only the ones the pair reaches.
    let names: Vec<String> = viewer
        .list_buckets()
        .send()
        .await
        .unwrap()
        .buckets()
        .iter()
        .filter_map(|b| b.name().map(str::to_owned))
        .collect();
    assert_eq!(names, ["photos"]);

    viewer
        .get_object()
        .bucket("photos")
        .key("2024/a.jpg")
        .send()
        .await
        .unwrap();
    for key in ["2023/b.jpg", "2024-old/c.jpg"] {
        let r = viewer.get_object().bucket("photos").key(key).send().await;
        denied(r.map(|_| ()).map_err(|e| code(&e)), key);
    }
    viewer
        .list_objects_v2()
        .bucket("photos")
        .prefix("2024/")
        .send()
        .await
        .unwrap();
    let r = viewer
        .list_objects_v2()
        .bucket("photos")
        .delimiter("/")
        .send()
        .await;
    denied(
        r.map(|_| ()).map_err(|e| code(&e)),
        "listing the parent folder",
    );
    let r = viewer
        .put_object()
        .bucket("photos")
        .key("2024/new.jpg")
        .body(ByteStream::from_static(b"x"))
        .send()
        .await;
    denied(
        r.map(|_| ()).map_err(|e| code(&e)),
        "a read-only pair writing",
    );

    writer
        .put_object()
        .bucket("logs")
        .key("app.log")
        .body(ByteStream::from_static(b"x"))
        .send()
        .await
        .unwrap();
    let r = writer.create_bucket().bucket("mine").send().await;
    denied(r.map(|_| ()).map_err(|e| code(&e)), "creating a bucket");
    let r = writer.delete_bucket().bucket("logs").send().await;
    denied(
        r.map(|_| ()).map_err(|e| code(&e)),
        "deleting its own bucket",
    );
    let r = writer
        .copy_object()
        .bucket("logs")
        .key("stolen.jpg")
        .copy_source("photos/2024/a.jpg")
        .send()
        .await;
    denied(
        r.map(|_| ()).map_err(|e| code(&e)),
        "copying from a folder it does not reach",
    );
    let delete = aws_sdk_s3::types::Delete::builder()
        .objects(
            aws_sdk_s3::types::ObjectIdentifier::builder()
                .key("app.log")
                .build()
                .unwrap(),
        )
        .build()
        .unwrap();
    let r = writer
        .delete_objects()
        .bucket("photos")
        .delete(delete.clone())
        .send()
        .await;
    denied(
        r.map(|_| ()).map_err(|e| code(&e)),
        "a batch delete in another bucket",
    );
    writer
        .delete_objects()
        .bucket("logs")
        .delete(delete)
        .send()
        .await
        .unwrap();
}

/// Refused with 403 `AccessDenied`. An answer to HEAD has no body to carry the code, so there
/// only the status is seen.
macro_rules! refused {
    ($what:literal, $req:expr) => {{
        let err = $req.send().await.map(|_| ()).unwrap_err();
        let status = err.raw_response().map(|r| r.status().as_u16());
        assert!(
            status == Some(403) && err.code().is_none_or(|c| c == "AccessDenied"),
            "{}: {err:?}",
            $what
        );
    }};
}

#[tokio::test]
async fn a_write_only_pair_drops_objects_and_learns_nothing_back() {
    // A drop box: whoever holds the pair hands objects in, by one PUT or by a multipart upload
    // it can resume and abort, and gets nothing out: no download, no listing, not even whether
    // a key exists; and it deletes nothing, so what was dropped stays for whoever empties it.
    let mut dropper = pair("dropper", "dropper-secret");
    dropper.allow = Some(vec!["inbox".into()]);
    dropper.access = s3dal::access::Access::WriteOnly;
    let keys = [pair("admin", "admin-secret"), dropper];
    let server =
        TestServer::start_serving(Backend::from_env().await, Settings::default(), &keys, None)
            .await;
    let admin = client(&server.endpoint, "admin", "admin-secret");
    let dropper = client(&server.endpoint, "dropper", "dropper-secret");
    for bucket in ["inbox", "other"] {
        admin.create_bucket().bucket(bucket).send().await.unwrap();
    }
    for (bucket, key) in [("inbox", "earlier.txt"), ("other", "secret.txt")] {
        admin
            .put_object()
            .bucket(bucket)
            .key(key)
            .body(ByteStream::from_static(b"not yours"))
            .send()
            .await
            .unwrap();
    }

    dropper
        .put_object()
        .bucket("inbox")
        .key("report.txt")
        .body(ByteStream::from_static(b"dropped"))
        .send()
        .await
        .unwrap();
    let upload = dropper
        .create_multipart_upload()
        .bucket("inbox")
        .key("big.bin")
        .send()
        .await
        .unwrap();
    let id = upload.upload_id().unwrap();
    let part = dropper
        .upload_part()
        .bucket("inbox")
        .key("big.bin")
        .upload_id(id)
        .part_number(1)
        .body(ByteStream::from_static(b"part one"))
        .send()
        .await
        .unwrap();
    // Resuming an upload starts from the parts already sent.
    let listed = dropper
        .list_parts()
        .bucket("inbox")
        .key("big.bin")
        .upload_id(id)
        .send()
        .await
        .unwrap();
    assert_eq!(listed.parts().len(), 1);
    dropper
        .complete_multipart_upload()
        .bucket("inbox")
        .key("big.bin")
        .upload_id(id)
        .multipart_upload(
            CompletedMultipartUpload::builder()
                .parts(
                    CompletedPart::builder()
                        .part_number(1)
                        .e_tag(part.e_tag().unwrap())
                        .build(),
                )
                .build(),
        )
        .send()
        .await
        .unwrap();
    let abandoned = dropper
        .create_multipart_upload()
        .bucket("inbox")
        .key("abandoned.bin")
        .send()
        .await
        .unwrap();
    dropper
        .abort_multipart_upload()
        .bucket("inbox")
        .key("abandoned.bin")
        .upload_id(abandoned.upload_id().unwrap())
        .send()
        .await
        .unwrap();

    refused!(
        "GET",
        dropper.get_object().bucket("inbox").key("report.txt")
    );
    refused!(
        "HEAD",
        dropper.head_object().bucket("inbox").key("report.txt")
    );
    refused!("HEAD of the bucket", dropper.head_bucket().bucket("inbox"));
    refused!("ListBuckets", dropper.list_buckets());
    refused!("ListObjectsV2", dropper.list_objects_v2().bucket("inbox"));
    refused!("ListObjects", dropper.list_objects().bucket("inbox"));
    refused!(
        "ListObjectVersions",
        dropper.list_object_versions().bucket("inbox")
    );
    refused!(
        "ListMultipartUploads",
        dropper.list_multipart_uploads().bucket("inbox")
    );
    refused!(
        "GetBucketLocation",
        dropper.get_bucket_location().bucket("inbox")
    );
    refused!(
        "GetObjectAttributes",
        dropper
            .get_object_attributes()
            .bucket("inbox")
            .key("report.txt")
            .object_attributes(aws_sdk_s3::types::ObjectAttributes::ObjectSize)
    );
    refused!(
        "DeleteObject",
        dropper.delete_object().bucket("inbox").key("earlier.txt")
    );
    let delete = aws_sdk_s3::types::Delete::builder()
        .objects(
            aws_sdk_s3::types::ObjectIdentifier::builder()
                .key("earlier.txt")
                .build()
                .unwrap(),
        )
        .build()
        .unwrap();
    refused!(
        "DeleteObjects",
        dropper.delete_objects().bucket("inbox").delete(delete)
    );
    // A copy reads its source: inside the box it would show what another dropper left, and
    // from outside it would carry anything out.
    refused!(
        "a copy inside its bucket",
        dropper
            .copy_object()
            .bucket("inbox")
            .key("mine.txt")
            .copy_source("inbox/earlier.txt")
    );
    refused!(
        "a copy from another bucket",
        dropper
            .copy_object()
            .bucket("inbox")
            .key("stolen.txt")
            .copy_source("other/secret.txt")
    );
    refused!(
        "a PUT outside its bucket",
        dropper
            .put_object()
            .bucket("other")
            .key("x.txt")
            .body(ByteStream::from_static(b"x"))
    );

    // What it dropped arrived whole, and nothing it tried to delete is gone.
    for (key, body) in [
        ("report.txt", &b"dropped"[..]),
        ("big.bin", b"part one"),
        ("earlier.txt", b"not yours"),
    ] {
        let got = admin
            .get_object()
            .bucket("inbox")
            .key(key)
            .send()
            .await
            .unwrap();
        assert_eq!(&got.body.collect().await.unwrap().into_bytes()[..], body);
    }
    let uploads = admin
        .list_multipart_uploads()
        .bucket("inbox")
        .send()
        .await
        .unwrap();
    assert!(uploads.uploads().is_empty(), "{uploads:?}");
}

fn rfc3339(t: SystemTime) -> String {
    use time::format_description::well_known::Rfc3339;
    time::OffsetDateTime::from(t).format(&Rfc3339).unwrap()
}

#[tokio::test]
async fn an_expired_pair_is_answered_as_an_unknown_key_from_its_instant_on() {
    // A pair handed out for a while must stop at the instant named, with no reload, and look to
    // its client exactly like a key that never existed: SDKs do not retry that answer. A pair
    // already expired does not keep the server from starting.
    let mut old = pair("old", "old-secret");
    old.expires = Some(s3dal::access::Expiry::parse("2001-01-01T00:00:00Z").unwrap());
    let mut keys = [
        pair("admin", "admin-secret"),
        pair("temporary", "temporary-secret"),
        old,
    ];
    let server =
        TestServer::start_serving(Backend::from_env().await, Settings::default(), &keys, None)
            .await;
    // Set once the server runs, as a reload would, so a slow start (the backend probe on a busy
    // machine) does not use up the pair's few seconds before the test does.
    let ends = SystemTime::now() + Duration::from_secs(3);
    keys[1].expires = Some(s3dal::access::Expiry::parse(&rfc3339(ends)).unwrap());
    server.auth.replace(&keys, &[]).unwrap();
    let temporary = client(&server.endpoint, "temporary", "temporary-secret");
    temporary
        .create_bucket()
        .bucket("bkt")
        .send()
        .await
        .unwrap();
    temporary
        .put_object()
        .bucket("bkt")
        .key("k")
        .body(ByteStream::from_static(b"x"))
        .send()
        .await
        .unwrap();
    // Signed while the pair was good, used after: the URL's own expiry is not what decides.
    let presigned = temporary
        .get_object()
        .bucket("bkt")
        .key("k")
        .presigned(presign_for(600))
        .await
        .unwrap();

    let unknown = client(&server.endpoint, "nobody", "nobody-secret")
        .list_buckets()
        .send()
        .await
        .unwrap_err();
    let old = client(&server.endpoint, "old", "old-secret")
        .list_buckets()
        .send()
        .await
        .unwrap_err();
    assert_eq!(old.code(), Some("InvalidAccessKeyId"), "{old:?}");
    assert_eq!(old.message(), unknown.message());

    if let Ok(left) = ends.duration_since(SystemTime::now()) {
        tokio::time::sleep(left + Duration::from_millis(100)).await;
    }
    let err = temporary.list_buckets().send().await.unwrap_err();
    assert_eq!(err.code(), Some("InvalidAccessKeyId"), "{err:?}");
    let (status, body) = send_presigned(&server, &presigned, None, b"").await;
    let body = String::from_utf8_lossy(&body);
    assert_eq!(status, 403, "{body}");
    assert!(body.contains("<Code>InvalidAccessKeyId</Code>"), "{body}");
}

#[tokio::test]
async fn every_configured_key_pair_signs_requests() {
    // Separate key pairs let each client or team hold, and later lose, a secret of its own.
    let keys = [pair("alice", "alice-secret"), pair("bob", "bob-secret")];
    let server =
        TestServer::start_serving(Backend::from_env().await, Settings::default(), &keys, None)
            .await;
    let alice = client(&server.endpoint, "alice", "alice-secret");
    let bob = client(&server.endpoint, "bob", "bob-secret");
    alice.create_bucket().bucket("bkt").send().await.unwrap();
    alice
        .put_object()
        .bucket("bkt")
        .key("k")
        .body(ByteStream::from_static(b"shared"))
        .send()
        .await
        .unwrap();
    // One tenant: every pair reaches the same buckets.
    let got = bob
        .get_object()
        .bucket("bkt")
        .key("k")
        .send()
        .await
        .unwrap();
    assert_eq!(
        &got.body.collect().await.unwrap().into_bytes()[..],
        b"shared"
    );

    // A secret signs only for its own access key.
    let mixed = client(&server.endpoint, "bob", "alice-secret");
    let err = mixed.list_buckets().send().await.unwrap_err();
    assert_eq!(err.code(), Some("SignatureDoesNotMatch"), "{err:?}");
    let stranger = client(&server.endpoint, "carol", "alice-secret");
    let err = stranger.list_buckets().send().await.unwrap_err();
    assert_eq!(err.code(), Some("InvalidAccessKeyId"), "{err:?}");
}

#[tokio::test]
async fn live_auth_refuses_missing_or_duplicate_key_pairs() {
    // Embedders build the key pairs without the CLI's checks, and a reload replaces them. Neither
    // may serve without keys, nor leave which of two secrets for one access key applies to
    // lookup order.
    assert!(server::LiveAuth::new(&[], &[]).is_err());
    let twice = [pair("a", "one"), pair("a", "two")];
    assert!(server::LiveAuth::new(&twice, &[]).is_err());
    let auth = server::LiveAuth::new(&[pair("a", "one")], &[]).unwrap();
    assert!(auth.replace(&twice, &[]).is_err());
}

/// A self-signed certificate for 127.0.0.1 and its key, as the PEM files `--tls-cert` and
/// `--tls-key` name.
struct TestCert {
    dir: tempfile::TempDir,
    pem: String,
    der: CertificateDer<'static>,
}

impl TestCert {
    fn new() -> Self {
        let rcgen::CertifiedKey { cert, signing_key } =
            rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_owned()]).unwrap();
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("cert.pem"), cert.pem()).unwrap();
        std::fs::write(dir.path().join("key.pem"), signing_key.serialize_pem()).unwrap();
        Self {
            dir,
            pem: cert.pem(),
            der: cert.der().clone(),
        }
    }

    fn cert(&self) -> PathBuf {
        self.dir.path().join("cert.pem")
    }

    fn key(&self) -> PathBuf {
        self.dir.path().join("key.pem")
    }

    fn acceptor(&self) -> TlsAcceptor {
        server::tls_acceptor(&self.cert(), &self.key()).unwrap().0
    }
}

async fn start_https(cert: &TestCert) -> TestServer {
    let keys = [pair(ACCESS_KEY, SECRET_KEY)];
    let backend = Backend::from_env().await;
    TestServer::start_serving(backend, Settings::default(), &keys, Some(cert.acceptor())).await
}

/// An SDK client that trusts `cert` and nothing else. It offers HTTP/2 and HTTP/1.1 by ALPN,
/// as the SDK's default client does.
fn https_client(server: &TestServer, cert: &TestCert) -> Client {
    let trust = TrustStore::empty().with_pem_certificate(cert.pem.as_bytes());
    let http = aws_smithy_http_client::Builder::new()
        .tls_provider(Provider::Rustls(CryptoMode::AwsLc))
        .tls_context(
            TlsContext::builder()
                .with_trust_store(trust)
                .build()
                .unwrap(),
        )
        .build_https();
    let config = client_config(&server.endpoint, ACCESS_KEY, SECRET_KEY).http_client(http);
    Client::from_conf(config.build())
}

#[tokio::test]
async fn https_serves_clients_that_trust_the_certificate() {
    // TLS keeps credentials and data private between client and gateway without a reverse
    // proxy in front.
    let cert = TestCert::new();
    let server = start_https(&cert).await;
    assert!(
        server.endpoint.starts_with("https://"),
        "{}",
        server.endpoint
    );
    let client = https_client(&server, &cert);
    client.create_bucket().bucket("bkt").send().await.unwrap();
    client
        .put_object()
        .bucket("bkt")
        .key("k")
        .body(ByteStream::from_static(b"over tls"))
        .send()
        .await
        .unwrap();
    let got = client
        .get_object()
        .bucket("bkt")
        .key("k")
        .send()
        .await
        .unwrap();
    assert_eq!(
        &got.body.collect().await.unwrap().into_bytes()[..],
        b"over tls"
    );
}

#[tokio::test]
async fn plaintext_requests_to_an_https_port_get_no_http_response() {
    // A client set up with http:// by mistake must fail rather than be served in the clear.
    let cert = TestCert::new();
    let server = start_https(&cert).await;
    let addr = server.endpoint.trim_start_matches("https://");
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(b"GET / HTTP/1.1\r\nhost: 127.0.0.1\r\nconnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut response = Vec::new();
    // The server may close with a TLS alert or reset the connection; either way it ends.
    let read = tokio::time::timeout(Duration::from_secs(10), stream.read_to_end(&mut response));
    let _ = read.await.expect("the server closes the connection");
    assert!(
        !response.starts_with(b"HTTP/"),
        "{}",
        String::from_utf8_lossy(&response)
    );
    // The failed handshake ends only that connection.
    https_client(&server, &cert)
        .list_buckets()
        .send()
        .await
        .unwrap();
}

#[tokio::test]
async fn https_offers_http2_and_http1_by_alpn() {
    // Clients choose HTTP/2 during the TLS handshake; one that speaks only HTTP/1.1 must still
    // be served, as on plaintext.
    let cert = TestCert::new();
    let server = start_https(&cert).await;
    let addr = server.endpoint.trim_start_matches("https://");

    let h2 = tls_connect(addr, &cert, &[b"h2", b"http/1.1"]).await;
    assert_eq!(h2.get_ref().1.alpn_protocol(), Some(&b"h2"[..]));

    // A client that offers no protocol at all speaks HTTP/1.1, which HTTP/2 over TLS rules out.
    for offer in [&[&b"http/1.1"[..]][..], &[]] {
        let mut h1 = tls_connect(addr, &cert, offer).await;
        assert_eq!(h1.get_ref().1.alpn_protocol(), offer.first().copied());
        h1.write_all(b"GET / HTTP/1.1\r\nhost: 127.0.0.1\r\nconnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut response = Vec::new();
        let _ = h1.read_to_end(&mut response).await;
        // Unsigned, so refused, but answered over HTTP/1.1.
        assert!(
            response.starts_with(b"HTTP/1.1 403"),
            "{offer:?}: {}",
            String::from_utf8_lossy(&response)
        );
    }
}

/// Completes a TLS handshake with the server at `addr`, offering the given ALPN protocols.
async fn tls_connect(
    addr: &str,
    cert: &TestCert,
    offer: &[&[u8]],
) -> tokio_rustls::client::TlsStream<TcpStream> {
    let mut roots = RootCertStore::empty();
    roots.add(cert.der.clone()).unwrap();
    let mut config = ClientConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = offer.iter().map(|p| p.to_vec()).collect();
    let tcp = TcpStream::connect(addr).await.unwrap();
    let name = ServerName::try_from("127.0.0.1").unwrap();
    TlsConnector::from(Arc::new(config))
        .connect(name, tcp)
        .await
        .unwrap()
}

#[tokio::test]
async fn stalled_connections_are_closed() {
    // A client that connects and stalls must not hold its socket for good: enough of them
    // exhaust the server's file descriptors.
    let keys = [pair(ACCESS_KEY, SECRET_KEY)];
    let cert = TestCert::new();
    let http = TestServer::start_fs().await;
    let https = TestServer::start_serving(
        Backend::fs().await,
        Settings::default(),
        &keys,
        Some(cert.acceptor()),
    )
    .await;
    let addr = |server: &TestServer| {
        let endpoint = &server.endpoint;
        endpoint[endpoint.find("://").unwrap() + 3..].to_owned()
    };
    let silent = TcpStream::connect(addr(&http)).await.unwrap();
    let mut partial = TcpStream::connect(addr(&http)).await.unwrap();
    partial
        .write_all(b"GET / HTTP/1.1\r\nhost: 127.0.0.1\r\n")
        .await
        .unwrap();
    let mut preface = TcpStream::connect(addr(&http)).await.unwrap();
    preface.write_all(b"PRI * HTTP/2.0\r\n").await.unwrap();
    let silent_tls = TcpStream::connect(addr(&https)).await.unwrap();
    let silent_after_tls = tls_connect(&addr(&https), &cert, &[b"http/1.1"]).await;
    let silent_after_h2 = tls_connect(&addr(&https), &cert, &[b"h2"]).await;
    // A request answered on a later connection means each server has accepted the stalled ones
    // before it (the listen queue is first in, first out) and started their timers.
    let (status, _) = raw_request(&http.endpoint, "GET", "/", &[], b"").await;
    assert_eq!(status, 403);
    https_client(&https, &cert)
        .list_buckets()
        .send()
        .await
        .unwrap();

    // Jump past the server's 30 seconds at once, then wait in real time. Left paused, the clock
    // would also jump to the test's own deadline before the runtime saw a close, which loopback
    // delivers only after the timer that caused it has run.
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(31)).await;
    tokio::time::resume();
    // With whether the server speaks first: over HTTP/2 it sends its settings before it reads
    // the client's preface.
    let stalled: [(&str, bool, Box<dyn AsyncRead + Unpin>); 6] = [
        ("silent", false, Box::new(silent)),
        ("partial headers", false, Box::new(partial)),
        ("partial HTTP/2 preface", false, Box::new(preface)),
        ("silent over TLS", false, Box::new(silent_tls)),
        ("silent after TLS", false, Box::new(silent_after_tls)),
        ("silent after TLS, h2", true, Box::new(silent_after_h2)),
    ];
    for (what, speaks_first, mut stream) in stalled {
        let mut rest = Vec::new();
        let read = tokio::time::timeout(Duration::from_secs(10), stream.read_to_end(&mut rest));
        // Closed or reset, either way ended, and with no response.
        let _ = read.await.unwrap_or_else(|_| panic!("{what}: still open"));
        assert!(
            speaks_first || rest.is_empty(),
            "{what}: {}",
            String::from_utf8_lossy(&rest)
        );
    }
}

/// Opens an HTTP/2 connection with prior knowledge, as clients do on plaintext, and drives it on
/// a task of its own, which ends with the connection.
async fn h2_connect(addr: &str) -> (SendRequest<Bytes>, JoinHandle<Result<(), h2::Error>>) {
    let tcp = TcpStream::connect(addr).await.unwrap();
    let (requests, connection) = h2::client::handshake(tcp).await.unwrap();
    (requests, tokio::spawn(connection))
}

/// Sends an unsigned `GET /`, which is refused, and reads the whole answer.
async fn h2_refused_get(requests: &mut SendRequest<Bytes>, endpoint: &str) {
    poll_fn(|cx| requests.poll_ready(cx)).await.unwrap();
    let get = Request::get(format!("{endpoint}/"))
        .version(Version::HTTP_2)
        .body(())
        .unwrap();
    let (response, _) = requests.send_request(get, true).unwrap();
    let response = response.await.unwrap();
    assert_eq!(response.status(), 403);
    let mut body = response.into_body();
    while let Some(chunk) = body.data().await {
        chunk.unwrap();
    }
}

#[tokio::test]
async fn idle_http2_connections_are_closed_but_busy_ones_are_not() {
    // An HTTP/2 client that keeps its connection open and sends nothing must not hold the socket
    // for good. A connection with a request still running must stay, or a long download would be
    // cut short. (An upload that stalls as long ends by its own timeout; see
    // a_request_body_that_stalls_ends_with_request_timeout.)
    let server = TestServer::start_fs().await;
    server.create_bucket_dir("bkt").await;
    // Far more than the server can hand over before the client reads. hyper gives the stream
    // each chunk the backend reads, up to 2 MiB on fs, whatever the client's window, and waits
    // only for the next one; a body handed over whole is no longer in flight.
    let content = vec![7; 8 << 20];
    server.plant("bkt", "k", &content).await;
    let addr = server.endpoint.trim_start_matches("http://");

    let (mut idle, idle_connection) = h2_connect(addr).await;
    h2_refused_get(&mut idle, &server.endpoint).await;

    // Presigned, so no SigV4 headers need computing here.
    let get = server
        .client
        .get_object()
        .bucket("bkt")
        .key("k")
        .presigned(presign_for(300))
        .await
        .unwrap();
    let mut request = Request::get(get.uri()).version(Version::HTTP_2);
    for (name, value) in get.headers() {
        request = request.header(name, value);
    }
    let (mut busy, _busy_connection) = h2_connect(addr).await;
    poll_fn(|cx| busy.poll_ready(cx)).await.unwrap();
    let (downloaded, _) = busy.send_request(request.body(()).unwrap(), true).unwrap();
    // The headers have come; the rest of the body waits for the client to read.
    let downloaded = downloaded.await.unwrap();
    assert_eq!(downloaded.status(), 200);

    // As in stalled_connections_are_closed: past the server's 30 seconds at once, then real time.
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(31)).await;
    tokio::time::resume();

    tokio::time::timeout(Duration::from_secs(10), idle_connection)
        .await
        .expect("the idle connection is still open")
        .unwrap()
        .unwrap();
    // It was told to go away, rather than cut off: a client then opens a new connection.
    let Err(err) = idle.ready().await else {
        panic!("the idle connection still takes requests");
    };
    assert!(
        err.is_go_away() && err.is_remote() && err.reason() == Some(h2::Reason::NO_ERROR),
        "{err:?}"
    );

    let mut body = downloaded.into_body();
    let mut got = Vec::new();
    while let Some(chunk) = body.data().await {
        let chunk = chunk.unwrap();
        body.flow_control().release_capacity(chunk.len()).unwrap();
        got.extend_from_slice(&chunk);
    }
    assert!(got == content, "{} of {} bytes", got.len(), content.len());
    // Nor was it told to go away later: it still takes requests.
    h2_refused_get(&mut busy, &server.endpoint).await;
}

/// The head of a presigned PUT of `bkt/k` with an 8-byte body.
async fn presigned_put_head(server: &TestServer) -> String {
    let put = server
        .client
        .put_object()
        .bucket("bkt")
        .key("k")
        .presigned(presign_for(300))
        .await
        .unwrap();
    let host = server.endpoint.trim_start_matches("http://");
    let path = put.uri().strip_prefix(&server.endpoint).unwrap();
    let mut head = format!("PUT {path} HTTP/1.1\r\nhost: {host}\r\ncontent-length: 8\r\n");
    for (name, value) in put.headers() {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    head
}

/// Sends the request head `head` with `Expect: 100-continue` and returns the connection once
/// the server has answered 100 Continue, which it does as it starts to read the body.
async fn until_continue(host: &str, head: &str) -> TcpStream {
    let mut stream = TcpStream::connect(host).await.unwrap();
    let head = format!("{head}expect: 100-continue\r\n\r\n");
    stream.write_all(head.as_bytes()).await.unwrap();
    let mut interim = Vec::new();
    while !interim.ends_with(b"\r\n\r\n") {
        interim.push(stream.read_u8().await.unwrap());
    }
    assert!(
        interim.starts_with(b"HTTP/1.1 100 "),
        "{}",
        String::from_utf8_lossy(&interim)
    );
    stream
}

/// What the server sends on `stream` until it closes it, which must be within ten seconds.
async fn rest_of(mut stream: TcpStream) -> String {
    let mut rest = Vec::new();
    let read = tokio::time::timeout(Duration::from_secs(10), stream.read_to_end(&mut rest));
    read.await.expect("the server answers and closes").unwrap();
    String::from_utf8_lossy(&rest).into_owned()
}

#[tokio::test]
async fn a_request_body_that_stalls_ends_with_request_timeout() {
    // A client that stops halfway through a body must not hold its request, socket and task for
    // good, nor keep an HTTP/2 connection from being closed as idle. Unsigned form uploads count
    // too: s3s reads their fields before it checks access. AWS answers 400 RequestTimeout.
    let server = TestServer::start_fs().await;
    server.create_bucket_dir("bkt").await;
    let host = server.endpoint.trim_start_matches("http://");
    let form = format!(
        "POST /bkt HTTP/1.1\r\nhost: {host}\r\ncontent-type: multipart/form-data; boundary=b\r\n\
         content-length: 1000\r\n"
    );
    let mut stalled = Vec::new();
    for head in [presigned_put_head(&server).await, form] {
        stalled.push(until_continue(host, &head).await);
    }

    // As in stalled_connections_are_closed: past the server's 30 seconds at once, then real time.
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(31)).await;
    tokio::time::resume();
    for stream in stalled {
        let response = rest_of(stream).await;
        assert!(response.starts_with("HTTP/1.1 400"), "{response}");
        assert!(
            response.contains("<Code>RequestTimeout</Code>"),
            "{response}"
        );
    }
    assert!(!server.exists("bkt/k").await);
    server.assert_no_temp_files().await;
}

#[tokio::test]
async fn new_connections_are_refused_while_shutdown_drains() {
    // While the requests in flight finish, a new client must be refused at once, so it goes to
    // another instance. Still listening, the server would have the kernel queue it and reset it
    // when the drain ends, up to ten seconds later and after it may have sent its request.
    let mut server = TestServer::start_fs().await;
    server.create_bucket_dir("bkt").await;
    let host = server.endpoint.trim_start_matches("http://").to_owned();
    let mut upload = until_continue(&host, &presigned_put_head(&server).await).await;
    upload.write_all(b"half").await.unwrap();

    server.shut_down();
    // A connect that meets the listener closing is reset rather than refused (macOS); either
    // way the client learns at once.
    let refused = async {
        loop {
            match TcpStream::connect(&host).await {
                Err(err)
                    if matches!(
                        err.kind(),
                        std::io::ErrorKind::ConnectionRefused | std::io::ErrorKind::ConnectionReset
                    ) =>
                {
                    return;
                }
                Err(err) => panic!("{err}"),
                Ok(_) => tokio::time::sleep(Duration::from_millis(20)).await,
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(5), refused)
        .await
        .expect("new connections are still taken while the server drains");

    // The upload in flight still completes.
    upload.write_all(b"rest").await.unwrap();
    let response = rest_of(upload).await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert_eq!(server.read("bkt/k").await, b"halfrest");
}

#[tokio::test]
async fn an_idle_http2_client_that_ignores_the_goaway_is_dropped() {
    // Shutting an idle HTTP/2 connection down gracefully ends only once the client has answered
    // the server's ping. A client that never answers must not keep its socket that way.
    let server = TestServer::start_fs().await;
    let addr = server.endpoint.trim_start_matches("http://");
    let mut silent = TcpStream::connect(addr).await.unwrap();
    // The preface and an empty SETTINGS frame, then nothing, not even an acknowledgement.
    silent
        .write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\0\0\0\x04\0\0\0\0\0")
        .await
        .unwrap();
    // As in stalled_connections_are_closed: answered later, so the server has taken the preface.
    let (status, _) = raw_request(&server.endpoint, "GET", "/", &[], b"").await;
    assert_eq!(status, 403);

    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(31)).await;
    tokio::time::resume();
    // Frames up to the GOAWAY: its 9-byte header holds the payload length and the type, 7.
    let mut header = [0; 9];
    while header[3] != 7 {
        silent.read_exact(&mut header).await.unwrap();
        let len = u32::from_be_bytes([0, header[0], header[1], header[2]]);
        let mut payload = vec![0; len as usize];
        silent.read_exact(&mut payload).await.unwrap();
    }

    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(6)).await;
    tokio::time::resume();
    let mut rest = Vec::new();
    let read = tokio::time::timeout(Duration::from_secs(10), silent.read_to_end(&mut rest));
    // Closed or reset, either way ended.
    let _ = read.await.expect("the connection is still open");
}

#[tokio::test]
async fn an_error_answered_before_the_body_is_read_reaches_the_client() {
    // A request refused before its body is read, here for its bucket name, is answered while the
    // client is still sending the body. Closing a socket on unread data makes the kernel reset
    // the connection, and the client's next write fails: curl reports "Send failure: Broken
    // pipe" and never shows the error. The server must read the rest and discard it.
    let server = TestServer::start_fs().await;
    let host = server.endpoint.trim_start_matches("http://").to_owned();
    let (mut reader, mut writer) = TcpStream::connect(&host).await.unwrap().into_split();
    // More than the socket buffers of both ends hold together, so it is all sent only if the
    // server reads it.
    let body = vec![0; 16 << 20];
    let upload = tokio::spawn(async move {
        let head = format!(
            "PUT /b/k HTTP/1.1\r\nhost: {host}\r\ncontent-length: {}\r\n\r\n",
            body.len()
        );
        writer.write_all(head.as_bytes()).await?;
        writer.write_all(&body).await
    });
    let mut response = Vec::new();
    let read = tokio::time::timeout(Duration::from_secs(10), reader.read_to_end(&mut response));
    let _ = read.await.expect("the server closes the connection");
    let sent = upload.await.unwrap();
    let response = String::from_utf8_lossy(&response);
    assert!(sent.is_ok(), "{sent:?}, response: {response}");
    assert!(response.starts_with("HTTP/1.1 400"), "{response}");
    assert!(
        response.contains("<Code>InvalidBucketName</Code>"),
        "{response}"
    );
}

/// What the binary logs after the lines [`start_binary`] returns.
type Log = tokio::io::Lines<tokio::io::BufReader<tokio::process::ChildStderr>>;

/// Starts the `s3dal` binary on fs at `root`, with its log on a pipe and, when given, at most
/// `max_files` file descriptors. Returns it with the log lines up to the one that says it
/// listens, and the rest of the log.
async fn start_binary(
    root: &std::path::Path,
    max_files: Option<u32>,
) -> (tokio::process::Child, Vec<String>, Log) {
    use tokio::io::AsyncBufReadExt;
    let bin = env!("CARGO_BIN_EXE_s3dal");
    let mut command = match max_files {
        None => tokio::process::Command::new(bin),
        // A shell builtin; exec keeps the limit for s3dal.
        Some(n) => {
            let mut sh = tokio::process::Command::new("/bin/sh");
            sh.arg("-c")
                .arg(format!("ulimit -n {n} && exec \"$0\" \"$@\""))
                .arg(bin);
            sh
        }
    };
    let mut child = command
        .args(["serve", "--backend", "fs", "--address", "127.0.0.1:0"])
        .arg("--backend-opt")
        .arg(format!("root={}", root.display()))
        .env_clear()
        .env("S3DAL_ACCESS_KEY", ACCESS_KEY)
        .env("S3DAL_SECRET_KEY", SECRET_KEY)
        .env("S3DAL_LOG_LEVEL", "info")
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut log = tokio::io::BufReader::new(child.stderr.take().unwrap()).lines();
    let listening = async {
        let mut lines = Vec::new();
        while let Some(line) = log.next_line().await.unwrap() {
            let done = line.contains("listening on");
            lines.push(line);
            if done {
                return lines;
            }
        }
        panic!("s3dal exited before listening: {lines:#?}");
    };
    let lines = tokio::time::timeout(Duration::from_secs(30), listening)
        .await
        .expect("s3dal listens");
    (child, lines, log)
}

#[cfg(unix)]
#[tokio::test]
async fn the_binary_stops_gracefully_on_sigterm() {
    // Docker, systemd and Kubernetes stop services with SIGTERM. Killed by it, s3dal would cut
    // requests off mid-upload, and as PID 1 in a container it would not stop at all.
    let root = tempfile::tempdir().unwrap();
    let (mut child, _, _) = start_binary(root.path(), None).await;
    let pid = child.id().unwrap().to_string();
    let kill = std::process::Command::new("kill")
        .args(["-TERM", &pid])
        .status()
        .unwrap();
    assert!(kill.success());
    let status = tokio::time::timeout(Duration::from_secs(15), child.wait())
        .await
        .expect("s3dal exits on SIGTERM")
        .unwrap();
    assert!(status.success(), "{status}");
}

#[tokio::test]
async fn logs_written_to_a_pipe_carry_no_color_codes() {
    // `docker logs`, journald and log files are not terminals; escape codes there garble every
    // line and break searching the log for a request id.
    let root = tempfile::tempdir().unwrap();
    let (_child, lines, _) = start_binary(root.path(), None).await;
    for line in &lines {
        assert!(!line.contains('\x1b'), "{line:?}");
    }
    assert!(lines.iter().any(|l| l.contains("backend=fs")), "{lines:#?}");
}

#[cfg(unix)]
#[tokio::test]
async fn a_server_out_of_file_descriptors_waits_before_accepting_again() {
    // Out of file descriptors, accept fails. Linux leaves the connection queued and the listener
    // ready, so retried at once, accept fails again in a loop that pins a core and floods the
    // log; macOS resets the connection instead, so retried at once, it resets every queued
    // client. The server must wait instead, and serve again once connections have closed.
    let root = tempfile::tempdir().unwrap();
    // About a dozen go to the runtime, the listener and stdio; the connections below take the
    // rest, and the server holds each until its first bytes are due.
    let (_child, lines, mut log) = start_binary(root.path(), Some(32)).await;
    let endpoint = lines
        .last()
        .and_then(|line| line.split("listening on ").nth(1))
        .unwrap()
        .to_owned();
    let addr = endpoint.trim_start_matches("http://");
    let mut held = Vec::new();
    for _ in 0..48 {
        held.push(TcpStream::connect(addr).await.unwrap());
    }
    let mut failed = 0;
    let count = async {
        while let Some(line) = log.next_line().await.unwrap() {
            if line.contains("cannot accept connection") {
                failed += 1;
            }
        }
    };
    let _ = tokio::time::timeout(Duration::from_secs(3), count).await;
    assert!(failed > 0, "the server never ran out of file descriptors");
    // One attempt a second, and the one that failed first.
    assert!(failed <= 5, "{failed} failed accepts in 3 seconds");

    drop(held);
    // Read on, so the server never blocks writing its log.
    tokio::spawn(async move { while let Ok(Some(_)) = log.next_line().await {} });
    // The server frees its descriptors only as it notices the held connections closed, and
    // until then macOS resets what it fails to accept, so a client may have to try again.
    let served = async {
        loop {
            match status_of_get(addr).await {
                Ok(status) => return status,
                Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
            }
        }
    };
    let status = tokio::time::timeout(Duration::from_secs(10), served)
        .await
        .expect("the server takes connections again");
    assert_eq!(status, 403);
}

/// The status of an unsigned `GET /`, or the error that ended the connection first.
async fn status_of_get(addr: &str) -> std::io::Result<u16> {
    let mut stream = TcpStream::connect(addr).await?;
    let head = format!("GET / HTTP/1.1\r\nhost: {addr}\r\nconnection: close\r\n\r\n");
    stream.write_all(head.as_bytes()).await?;
    let mut response = Vec::new();
    stream.read_to_end(&mut response).await?;
    response
        .get(9..12)
        .and_then(|code| std::str::from_utf8(code).ok()?.parse().ok())
        .ok_or_else(|| std::io::Error::other("no status line"))
}

#[tokio::test]
async fn temporary_files_of_cut_off_writes_are_removed_at_startup() {
    // An fs write goes to a temporary file first, which a shutdown or a crash mid-write leaves
    // behind with nothing to remove it, so restarts would fill the disk. A file still being
    // written, by another instance on the same root, has a recent mtime and must stay.
    let root = tempfile::tempdir().unwrap();
    let tmp = root.path().join(".s3dal").join("tmp");
    std::fs::create_dir_all(&tmp).unwrap();
    let (cut_off, live) = (tmp.join("object.cut-off"), tmp.join("object.live"));
    for path in [&cut_off, &live] {
        std::fs::write(path, b"partial").unwrap();
    }
    // Older than the default stale-upload age of a day.
    let written = SystemTime::now() - Duration::from_secs(25 * 60 * 60);
    std::fs::File::options()
        .write(true)
        .open(&cut_off)
        .unwrap()
        .set_modified(written)
        .unwrap();

    let (_child, mut lines, mut log) = start_binary(root.path(), None).await;
    let swept = async {
        loop {
            if let Some(line) = lines.iter().find(|l| l.contains("stale temporary files")) {
                return line.clone();
            }
            lines.push(log.next_line().await.unwrap().expect("s3dal runs"));
        }
    };
    let line = tokio::time::timeout(Duration::from_secs(10), swept)
        .await
        .expect("the startup sweep removes the stale file");
    assert!(line.contains("removed=1"), "{line}");
    assert!(!cut_off.exists());
    assert!(live.exists());
}

#[test]
fn help_does_not_show_secrets_from_the_environment() {
    // `--help` shows each flag's environment variable with its current value, and help output
    // ends up in terminals, CI logs and bug reports. Backend options carry upstream credentials,
    // as the secret key is s3dal's own.
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_s3dal"))
        .args(["serve", "--help"])
        .env_clear()
        .env(
            "S3DAL_BACKEND_OPTS",
            "root=/srv,secret_access_key=upstream-secret",
        )
        .env("S3DAL_SECRET_KEY", "gateway-secret")
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let help = String::from_utf8(output.stdout).unwrap();
    // Still named, so operators know the variables exist.
    for name in ["S3DAL_BACKEND_OPTS", "S3DAL_SECRET_KEY"] {
        assert!(help.contains(name), "{help}");
    }
    for secret in ["upstream-secret", "gateway-secret"] {
        assert!(!help.contains(secret), "{help}");
    }
}

#[tokio::test]
async fn an_unusable_certificate_or_key_fails_at_startup() {
    // Found at startup, the error names the file. Found at the first handshake, every client
    // fails with an error that names nothing on the server.
    let one = TestCert::new();
    let other = TestCert::new();
    let Err(err) = server::tls_acceptor(&one.cert(), &other.key()) else {
        panic!("a key of another certificate was accepted");
    };
    assert!(
        format!("{err:#}").contains(&other.key().display().to_string()),
        "{err:#}"
    );
    let missing = one.dir.path().join("missing.pem");
    let Err(err) = server::tls_acceptor(&missing, &one.key()) else {
        panic!("a missing certificate was accepted");
    };
    assert!(format!("{err:#}").contains("missing.pem"), "{err:#}");
}

fn is_request_id(id: &str) -> bool {
    id.len() == 16 && id.bytes().all(|b| matches!(b, b'0'..=b'9' | b'A'..=b'F'))
}

/// The request id of an error response: from its `x-amz-request-id` header, and from the
/// `RequestId` of its document.
fn request_ids<E>(err: &SdkError<E, HttpResponse>) -> (String, String) {
    let raw = err.raw_response().expect("an HTTP response");
    let header = raw
        .headers()
        .get("x-amz-request-id")
        .expect("x-amz-request-id");
    let body = String::from_utf8_lossy(raw.body().bytes().expect("a buffered error body"));
    let doc = body
        .split_once("<RequestId>")
        .and_then(|(_, rest)| rest.split_once("</RequestId>"))
        .unwrap_or_else(|| panic!("no RequestId in {body}"))
        .0;
    (header.to_owned(), doc.to_owned())
}

#[tokio::test]
async fn every_response_carries_its_own_request_id() {
    // Clients log the id of each request so that a failure can be found on the server; an id
    // shared by two requests would point at the wrong one.
    let server = TestServer::start().await;
    let first = server.client.list_buckets().send().await.unwrap();
    let second = server.client.list_buckets().send().await.unwrap();
    let (first, second) = (first.request_id().unwrap(), second.request_id().unwrap());
    assert!(is_request_id(first), "{first}");
    assert!(is_request_id(second), "{second}");
    assert_ne!(first, second);
    // A HEAD error has no document; the header is all the client gets.
    let err = server
        .client
        .head_bucket()
        .bucket("missing")
        .send()
        .await
        .unwrap_err();
    let id = err
        .raw_response()
        .unwrap()
        .headers()
        .get("x-amz-request-id");
    assert!(id.is_some_and(is_request_id), "{err:?}");
}

#[tokio::test]
async fn error_documents_carry_the_request_id_of_their_response() {
    // A client may report the id from either place, and both must lead to the same request
    // (ceph s3-tests `test_object_requestid_matches_header_on_error`). Errors come from s3dal
    // and from s3s itself, before s3dal sees the request; both must carry it.
    let server = TestServer::start().await;
    server.create_bucket_dir("bkt").await;
    let from_s3dal = server
        .client
        .get_object()
        .bucket("bkt")
        .key("missing")
        .send()
        .await
        .unwrap_err();
    assert_eq!(from_s3dal.code(), Some("NoSuchKey"), "{from_s3dal:?}");
    let stranger = client(&server.endpoint, "unknown-access", "whatever");
    let from_auth = stranger.list_buckets().send().await.unwrap_err();
    assert_eq!(
        from_auth.code(),
        Some("InvalidAccessKeyId"),
        "{from_auth:?}"
    );
    let from_routing = server
        .client
        .list_objects_v2()
        .bucket("Not_A_Bucket")
        .send()
        .await
        .unwrap_err();
    assert_eq!(
        from_routing.code(),
        Some("InvalidBucketName"),
        "{from_routing:?}"
    );

    let ids = [
        request_ids(&from_s3dal),
        request_ids(&from_auth),
        request_ids(&from_routing),
    ];
    for (header, doc) in &ids {
        assert!(is_request_id(header), "{header}");
        assert_eq!(header, doc);
    }
    assert_ne!(ids[0].0, ids[1].0);
}

#[tokio::test]
async fn an_error_document_inside_a_complete_200_carries_the_request_id() {
    // CompleteMultipartUpload reports a failure while assembling in the body of a 200 that has
    // already been sent. Its id must still match the header, or the failure cannot be traced.
    // The failure is a key/prefix conflict on fs, as in tests/multipart.rs.
    let server = TestServer::start_fs().await;
    server.create_bucket_dir("bkt").await;
    server.plant("bkt", "a/b", b"child").await;
    let upload = server
        .client
        .create_multipart_upload()
        .bucket("bkt")
        .key("a")
        .send()
        .await
        .unwrap();
    let id = upload.upload_id().unwrap();
    let part = server
        .client
        .upload_part()
        .bucket("bkt")
        .key("a")
        .upload_id(id)
        .part_number(1)
        .body(ByteStream::from_static(b"parent"))
        .send()
        .await
        .unwrap();
    let parts = CompletedMultipartUpload::builder()
        .parts(
            CompletedPart::builder()
                .part_number(1)
                .e_tag(part.e_tag().unwrap())
                .build(),
        )
        .build();
    let err = server
        .client
        .complete_multipart_upload()
        .bucket("bkt")
        .key("a")
        .upload_id(id)
        .multipart_upload(parts)
        .send()
        .await
        .unwrap_err();
    assert_eq!(err.raw_response().unwrap().status().as_u16(), 200);
    let (header, doc) = request_ids(&err);
    assert!(is_request_id(&header), "{header}");
    assert_eq!(header, doc);
}

/// What a tracing subscriber writes.
#[derive(Clone, Default)]
struct Logs(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Logs {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn error_logs_carry_the_request_id() {
    // The id a client reports is useful only if the server log shows it next to the error.
    // Whatever is logged while a request runs is in its span; s3s logs a refused signature at
    // the default level. The subscriber is this thread's, and the test runtime runs the server
    // on this thread.
    let logs = Logs::default();
    let sink = logs.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_max_level(tracing::Level::INFO)
        .with_writer(move || sink.clone())
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    // tracing caches, for all threads, whether a call site's events are wanted. While only one
    // subscriber exists it asks the thread that reaches the site first, which may be another
    // test's, with no subscriber. With a second one it asks each event's own thread instead.
    let _second = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());

    let server = TestServer::start().await;
    let stranger = client(&server.endpoint, "unknown-access", "whatever");
    let err = stranger.list_buckets().send().await.unwrap_err();
    let (id, _) = request_ids(&err);
    let text = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
    let line = text
        .lines()
        .find(|line| line.contains(&id))
        .unwrap_or_else(|| panic!("{id} is not in the log:\n{text}"));
    assert!(line.contains("InvalidAccessKeyId"), "{line}");
}

/// A server whose settings come from the config file `text` and reload from it, as `serve
/// --config` runs. Returns the server, its reload handle and the file.
async fn start_live(
    text: &str,
    tls: Option<(TlsAcceptor, server::LiveCert)>,
) -> (TestServer, Arc<Live>, tempfile::NamedTempFile) {
    let file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(file.path(), text).unwrap();
    // `--backend` as a flag: scripts/with-rustfs.sh exports S3DAL_BACKEND for the whole run.
    let argv: Vec<std::ffi::OsString> = vec![
        "s3dal".into(),
        "serve".into(),
        "--backend=fs".into(),
        "--config".into(),
        file.path().into(),
    ];
    let args = Cli::serve_from(&argv).unwrap();
    let (acceptor, cert) = tls.unzip();
    let backend = Backend::from_env().await;
    let server =
        TestServer::start_serving(backend, args.settings(), &args.credentials, acceptor).await;
    let live = Live::new(argv, args, server.dal.clone(), server.auth.clone(), cert);
    (server, Arc::new(live), file)
}

const ALICE: &str = "[[credentials]]\naccess-key = \"alice\"\nsecret-key = \"alice-secret\"\n";
const BOB: &str = "[[credentials]]\naccess-key = \"bob\"\nsecret-key = \"bob-secret\"\n";

#[tokio::test]
async fn a_config_reload_replaces_key_pairs_without_a_restart() {
    // Revoking a leaked key must take effect at once, and must not cut the uploads and
    // downloads of every other client the way a restart would.
    let (server, live, file) = start_live(ALICE, None).await;
    let alice = client(&server.endpoint, "alice", "alice-secret");
    let bob = client(&server.endpoint, "bob", "bob-secret");
    alice.list_buckets().send().await.unwrap();

    std::fs::write(file.path(), BOB).unwrap();
    live.reload().unwrap();
    bob.list_buckets().send().await.unwrap();
    let err = alice.list_buckets().send().await.unwrap_err();
    assert_eq!(err.code(), Some("InvalidAccessKeyId"), "{err:?}");
}

#[tokio::test]
async fn a_config_file_with_a_mistake_leaves_the_running_settings_alone() {
    // An edit saved halfway, or with a typo, must not lock every client out: the server keeps
    // what it runs with until the file is right.
    let (server, live, file) = start_live(&format!("region = \"eu-west-1\"\n{ALICE}"), None).await;
    let alice = client(&server.endpoint, "alice", "alice-secret");
    for broken in [
        // Not TOML.
        "[[credentials]\naccess-key = ",
        // Valid TOML, but the region would change while the key pairs cannot.
        "region = \"us-west-2\"\n[[credentials]]\naccess-key = \"a\"\nsecret-key = \"x\"\n\
         [[credentials]]\naccess-key = \"a\"\nsecret-key = \"y\"\n",
        // A log level that would enable nothing: the region must not change without it.
        &format!("region = \"us-west-2\"\nlog-level = \"verbose\"\n{ALICE}"),
    ] {
        std::fs::write(file.path(), broken).unwrap();
        assert!(live.reload().is_err(), "{broken}");
        alice.list_buckets().send().await.unwrap();
        assert_eq!(server.dal.settings().region, "eu-west-1");
    }
}

#[tokio::test]
async fn settings_that_need_a_restart_are_reported_rather_than_half_applied() {
    // The listener's address cannot move under its clients; the operator must learn that the
    // change waits for a restart instead of believing it is in effect.
    let (server, live, file) = start_live(ALICE, None).await;
    std::fs::write(
        file.path(),
        format!(
            "address = \"127.0.0.1:1\"\nregion = \"eu-west-1\"\nlog-max-size = \"1MiB\"\n{ALICE}"
        ),
    )
    .unwrap();
    live.reload().unwrap();
    // The log file stays open as it was; a new size limit waits for the restart that reopens it.
    assert_eq!(live.pending_restart(), ["address", "log-max-size"]);
    assert_eq!(server.dal.settings().region, "eu-west-1");
}

#[tokio::test]
async fn the_watcher_applies_an_edited_config_file_by_itself() {
    // Editing the file is the whole procedure; nobody has to find the process and signal it.
    let (server, live, file) = start_live(ALICE, None).await;
    let watcher = tokio::spawn(s3dal::live::watch(live));
    // Lets the watcher read the file as it was before the edit.
    tokio::time::sleep(Duration::from_millis(500)).await;
    std::fs::write(file.path(), BOB).unwrap();
    let bob = client(&server.endpoint, "bob", "bob-secret");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while bob.list_buckets().send().await.is_err() {
        assert!(tokio::time::Instant::now() < deadline, "not reloaded");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    watcher.abort();
}

#[tokio::test]
async fn a_renewed_certificate_is_served_without_a_restart() {
    // Certificates from ACME live for weeks; renewing one must not need a restart that cuts
    // every transfer in progress.
    let old = TestCert::new();
    let tls = server::tls_acceptor(&old.cert(), &old.key()).unwrap();
    let text = format!(
        "tls-cert = {:?}\ntls-key = {:?}\n{ALICE}",
        old.cert().display().to_string(),
        old.key().display().to_string()
    );
    let (server, live, _file) = start_live(&text, Some(tls)).await;
    let addr = server.endpoint.trim_start_matches("https://");
    tls_connect(addr, &old, &[b"http/1.1"]).await;

    // Renewal rewrites the files in place; the config file stays the same.
    let new = TestCert::new();
    std::fs::copy(new.cert(), old.cert()).unwrap();
    std::fs::copy(new.key(), old.key()).unwrap();
    live.reload().unwrap();
    // Verified against the new certificate alone, so this connects only if it is presented.
    tls_connect(addr, &new, &[b"http/1.1"]).await;
}

#[tokio::test]
async fn regression_fb20261225c_a_forwarded_debug_log_does_not_feed_itself() {
    // At debug the HTTP client that sends the log logs each of its own requests: every batch
    // sent made the next one, thousands of requests a second from a server with nothing to do.
    let collector = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let to = format!("ndjson+http://{}/log", collector.local_addr().unwrap());
    let root = tempfile::tempdir().unwrap();
    let _server = tokio::process::Command::new(env!("CARGO_BIN_EXE_s3dal"))
        .args(["serve", "--backend", "fs", "--address", "127.0.0.1:0"])
        .arg("--backend-opt")
        .arg(format!("root={}", root.path().display()))
        .args(["--log-level", "debug", "--log-forward", &to])
        .env_clear()
        .env("S3DAL_ACCESS_KEY", ACCESS_KEY)
        .env("S3DAL_SECRET_KEY", SECRET_KEY)
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();

    let sent = Arc::new(AtomicUsize::new(0));
    let count = sent.clone();
    tokio::spawn(async move {
        loop {
            let (mut conn, _) = collector.accept().await.unwrap();
            let count = count.clone();
            tokio::spawn(async move {
                let mut read = Vec::new();
                loop {
                    let head = loop {
                        if let Some(at) = read.windows(4).position(|w| w == b"\r\n\r\n") {
                            break at + 4;
                        }
                        if conn.read_buf(&mut read).await.unwrap_or(0) == 0 {
                            return;
                        }
                    };
                    let len: usize = String::from_utf8_lossy(&read[..head])
                        .to_ascii_lowercase()
                        .lines()
                        .find_map(|line| line.strip_prefix("content-length:")?.trim().parse().ok())
                        .unwrap_or(0);
                    while read.len() < head + len {
                        if conn.read_buf(&mut read).await.unwrap_or(0) == 0 {
                            return;
                        }
                    }
                    read.drain(..head + len);
                    count.fetch_add(1, Ordering::Relaxed);
                    let answer = b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n";
                    if conn.write_all(answer).await.is_err() {
                        return;
                    }
                }
            });
        }
    });

    let started = std::time::Instant::now();
    while sent.load(Ordering::Relaxed) == 0 {
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "no log arrived"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // What starting up logged is through.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let before = sent.load(Ordering::Relaxed);
    tokio::time::sleep(Duration::from_secs(2)).await;
    let posts = sent.load(Ordering::Relaxed) - before;
    assert!(posts < 20, "{posts} requests in two seconds of nothing");
}

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! The server of the benchmark dashboard. It reads the iggy-bench runs of `--results-dir` and the
//! OMB runs of `--omb-results-dir`, answers the JSON API of the frontend, renders its pages on the
//! server, and draws the embed charts and preview cards of each run.

#![expect(
    clippy::future_not_send,
    reason = "actix-web handlers, middleware and test calls hold `HttpRequest`, `ServiceRequest` or \
              `ServiceResponse`, which share an `Rc`, and each actix worker polls them on its own thread"
)]

mod args;
mod artifacts;
mod cache;
mod card;
mod config;
mod dedicated_thread;
mod embed_cache;
mod error;
mod github;
mod handlers;
mod omb;
mod public_url;
mod render;

use crate::cache::CacheWatcher;
use actix_cors::Cors;
use actix_files as fs;
use actix_web::{
    App, HttpServer,
    http::header,
    middleware::{Compress, Logger, from_fn},
    web,
};
use args::IggyBenchDashboardServerArgs;
use bench_dashboard_shared::config::DashboardConfig;
use cache::{BenchmarkCache, SeriesBuilder};
use embed_cache::{BYTES_PER_GIB, EMBED_CACHE_DIR, EmbedCache};
use github::StarCount;
use handlers::AppState;
use handlers::omb::OmbState;
use handlers::pages::SiteState;
use handlers::{crawl, pages};
use omb::OmbCache;
use public_url::PublicUrl;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::Semaphore;
use tracing::{error, info, warn};
use tracing_subscriber::{
    EnvFilter,
    fmt::{self, format::Format},
    layer::SubscriberExt,
    util::SubscriberInitExt,
};

/// The frontend build, relative to the working directory, as the image and the README place it.
const FRONTEND_DIST_DIR: &str = "frontend/dist";

#[derive(Clone)]
struct ServerState {
    cache: Arc<BenchmarkCache>,
    _watcher: Arc<CacheWatcher>,
    series_builder: Arc<SeriesBuilder>,
    render_pool: Arc<render::PngRenderPool>,
    embed_cache: Arc<EmbedCache>,
    cache_dir: PathBuf,
    config: Arc<DashboardConfig>,
    omb_cache: Option<Arc<OmbCache>>,
    _omb_watcher: Option<Arc<CacheWatcher>>,
    github_stars: Arc<StarCount>,
    public_url: Option<PublicUrl>,
    /// Built once, outside the factory of the app, so the workers share one bound.
    render_slots: Arc<Semaphore>,
}

#[actix_web::main]
async fn main() -> Result<(), std::io::Error> {
    let args = IggyBenchDashboardServerArgs::parse();
    args.validate();

    let env_filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(&args.log_level));

    tracing_subscriber::registry()
        .with(fmt::layer().event_format(Format::default().with_thread_ids(true)))
        .with(env_filter)
        .try_init()
        .map_err(std::io::Error::other)?;

    let results_dir = args.results_dir.clone();
    let addr = args.server_addr();
    let cors_origins = args.cors_origins_list();

    let config = match config::load(&args.config) {
        Ok(config) => Arc::new(config),
        Err(e) => {
            error!("{}", e);
            std::process::exit(1);
        }
    };

    let cache = Arc::new(BenchmarkCache::new(results_dir.clone(), config.thresholds));
    info!("Starting cache load...");
    let start = std::time::Instant::now();
    if let Err(e) = cache.load() {
        error!("Failed to load cache: {}", e);
        std::process::exit(1);
    }
    let duration = start.elapsed();
    info!("Cache loaded in {:.2?}", duration);

    let reload = Arc::clone(&cache);
    let watcher = match CacheWatcher::new(move || reload.load(), &results_dir) {
        Ok(w) => Arc::new(w),
        Err(e) => {
            error!("Failed to initialize file watcher: {}", e);
            std::process::exit(1);
        }
    };

    let (omb_cache, omb_watcher) = args.omb_results_dir.as_deref().map(start_omb_cache).unzip();

    let series_builder = match SeriesBuilder::start(Arc::clone(&cache)) {
        Ok(builder) => Arc::new(builder),
        Err(e) => {
            error!("Failed to start the series build thread: {}", e);
            std::process::exit(1);
        }
    };

    let render_pool = match render::PngRenderPool::new() {
        Ok(pool) => Arc::new(pool),
        Err(e) => {
            error!("Failed to start the PNG render thread: {}", e);
            std::process::exit(1);
        }
    };

    let build = embed_cache::build_stamp().unwrap_or_else(|e| {
        let stamp = embed_cache::start_stamp();
        warn!(
            "Failed to hash the server binary for the embed cache: {e}. The cache uses the stamp \
             {stamp} of this start, so after a restart every embed file is built again"
        );
        stamp
    });
    let embed_cache = match EmbedCache::open(
        args.cache_dir.join(EMBED_CACHE_DIR),
        args.embed_cache_max_gib.saturating_mul(BYTES_PER_GIB),
        build,
    ) {
        Ok(opened) => Arc::new(opened),
        Err(e) => {
            error!("Failed to open the embed cache: {}", e);
            std::process::exit(1);
        }
    };

    let github_stars = Arc::new(StarCount::default());
    Arc::clone(&github_stars).refresh_hourly();

    let state = ServerState {
        cache: Arc::clone(&cache),
        _watcher: Arc::clone(&watcher),
        series_builder,
        render_pool,
        embed_cache,
        cache_dir: args.cache_dir.clone(),
        config,
        omb_cache,
        _omb_watcher: omb_watcher,
        github_stars,
        public_url: args.public_url.clone(),
        render_slots: pages::render_slots(),
    };

    info!("Starting server on {}", addr);
    info!("Results directory: {}", results_dir.display());
    if let Some(omb_results_dir) = &args.omb_results_dir {
        info!("OMB results directory: {}", omb_results_dir.display());
    } else {
        info!("OMB results directory: not set");
    }
    info!("Cache directory: {}", args.cache_dir.display());
    info!("Embed cache limit: {} GiB", args.embed_cache_max_gib);
    info!("Config file: {}", args.config.display());
    info!("Log level: {}", args.log_level);
    info!("CORS origins: {}", args.cors_origins);
    if let Some(public_url) = &args.public_url {
        info!("Public URL: {public_url}");
    } else {
        warn!(
            "Public URL: not set. robots.txt names no sitemap, /sitemap.xml answers 404, and the \
             pages have no canonical link and no preview image. Set --public-url on a public host"
        );
    }

    let server = HttpServer::new(move || {
        let state = state.clone();

        let cors = if cors_origins.contains(&"*".to_string()) {
            Cors::default()
                .allow_any_origin()
                .allowed_methods(vec!["GET"])
                .allowed_headers(vec![header::AUTHORIZATION, header::ACCEPT])
                .allowed_header(header::CONTENT_TYPE)
                .max_age(3600)
        } else {
            let origins = cors_origins.clone();
            Cors::default()
                .allowed_origin_fn(move |origin, _req_head| {
                    origins
                        .iter()
                        .any(|allowed| origin.as_bytes().ends_with(allowed.as_bytes()))
                })
                .allowed_methods(vec!["GET"])
                .allowed_headers(vec![header::AUTHORIZATION, header::ACCEPT])
                .allowed_header(header::CONTENT_TYPE)
                .max_age(3600)
        };

        App::new()
            .wrap(cors)
            .wrap(Logger::new(
                r#"%a "%r" %s %b "%{Referer}i" "%{User-Agent}i" %T"#,
            ))
            .wrap(Compress::default())
            .wrap(from_fn(crawl::noindex_api_and_embeds))
            .app_data(web::Data::new(AppState {
                cache: Arc::clone(&state.cache),
                series_builder: Arc::clone(&state.series_builder),
                render_pool: Arc::clone(&state.render_pool),
                embed_cache: Arc::clone(&state.embed_cache),
                cache_dir: state.cache_dir.clone(),
                config: Arc::clone(&state.config),
            }))
            .app_data(web::Data::new(OmbState {
                cache: state.omb_cache.clone(),
            }))
            .app_data(web::Data::from(Arc::clone(&state.github_stars)))
            .app_data(web::Data::new(SiteState {
                index_html: Path::new(FRONTEND_DIST_DIR).join("index.html"),
                public_url: state.public_url.clone(),
                config: Arc::clone(&state.config),
                runs: Arc::clone(&state.cache),
                omb_runs: state.omb_cache.clone(),
                render_slots: Arc::clone(&state.render_slots),
            }))
            .service(handlers::health_check)
            .service(handlers::list_benchmark_summaries)
            .service(handlers::get_dashboard_config)
            .service(handlers::get_github_stars)
            .service(handlers::get_benchmark_report_full)
            .service(handlers::get_benchmark_report_light)
            .service(handlers::get_benchmark_series)
            .service(handlers::get_test_artifacts_zip)
            // Only `/embed/omb/chart.png` and `/embed/omb/card.png` match an OMB and an iggy-bench
            // embed route. Both answer 400 for them, and this order names the missing OMB run id
            // in the error.
            .service(handlers::omb::embed_omb_chart_png)
            .service(handlers::omb::embed_omb_card_png)
            .service(handlers::omb::embed_omb_chart)
            .service(handlers::embed_chart_png)
            .service(handlers::embed_card_png)
            .service(handlers::embed_chart)
            .service(handlers::omb::list_omb_runs)
            .service(handlers::omb::get_omb_run)
            .service(handlers::omb::download_omb_result)
            .service(handlers::omb::download_omb_setup)
            // Keep this after every /api handler: actix matches services in registration order,
            // so the scope hides an /api handler registered after it.
            .service(web::scope("/api").default_service(web::to(handlers::unknown_api_path)))
            .service(crawl::robots_txt)
            .service(crawl::sitemap_xml)
            // Before the static files, which match every path and fall back to the default
            // service.
            .configure(pages::configure)
            .service(
                fs::Files::new("/", FRONTEND_DIST_DIR)
                    .index_file("index.html")
                    .use_last_modified(true),
            )
            .default_service(web::to(pages::not_found))
    })
    .bind(&addr)?
    .run();

    server.await?;

    Ok(())
}

/// Loads the OMB runs and watches their directory, or ends the process, as `main` does for the
/// iggy-bench runs.
fn start_omb_cache(omb_results_dir: &Path) -> (Arc<OmbCache>, Arc<CacheWatcher>) {
    let cache = Arc::new(OmbCache::new(omb_results_dir.to_path_buf()));
    info!("Starting OMB run cache load...");
    let start = Instant::now();
    if let Err(e) = cache.load() {
        error!("Failed to load OMB run cache: {}", e);
        std::process::exit(1);
    }
    info!("OMB run cache loaded in {:.2?}", start.elapsed());

    let reload = Arc::clone(&cache);
    match CacheWatcher::new(move || reload.load(), omb_results_dir) {
        Ok(watcher) => (cache, Arc::new(watcher)),
        Err(e) => {
            error!("Failed to initialize the OMB file watcher: {}", e);
            std::process::exit(1);
        }
    }
}

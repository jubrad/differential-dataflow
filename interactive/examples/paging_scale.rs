//! One verified, single-worker probe workload per process. See CHUNK_PAGING.md.
use interactive::{
    lower, parse,
    runtime::{chunk::paging::Pager, container::Updates},
    server::{host_time, Server},
};
use std::time::Instant;
use timely::progress::Antichain;

fn main() {
    let mut args = std::env::args().skip(1);
    let keys: u64 = args.next().expect("rows").parse().unwrap();
    let budget = args.next().expect("MiB or off");
    let count: u64 = args.next().expect("probe width").parse().unwrap();
    let pattern = args.next().expect("clustered or scattered");
    let epochs: usize = args.next().unwrap_or("31".into()).parse().unwrap();
    let frame = args
        .next()
        .map(|v| v.parse::<usize>().unwrap() * 1024)
        .unwrap_or(16 << 10);
    let order = args.next().unwrap_or_else(|| "ordered".to_string());
    assert!(matches!(order.as_str(), "ordered" | "striped"));
    let block = 1u64 << 20;
    assert!(
        order == "ordered" || keys % block == 0,
        "striped input needs whole blocks"
    );
    assert!(count > 0 && keys >= count && epochs > 0 && keys <= i64::MAX as u64 / 3);
    assert!(matches!(pattern.as_str(), "clustered" | "scattered"));
    timely::execute_directly(move |worker| {
        let pager = (budget != "off").then(|| {
            Pager::with_frame_bytes(
                std::env::temp_dir(),
                budget.parse::<usize>().unwrap() << 20,
                frame,
            )
        });
        let stats = || pager.as_ref().map(Pager::stats).unwrap_or_default();
        let mut run = || {
            let mut program = lower::lower_tree(parse::pipe::parse(
                r#"
            let dim = input 0 : (int, int);
            let probe = input 1 : (int, ());
            output "matches" = probe | join(dim, (k, ((), v)) -> (k, v));
        "#,
            ));
            interactive::passes::optimize(&mut program);
            let mut server = Server::new();
            server.install(worker, "p", &program).unwrap();
            let start = Instant::now();
            let mut t = 0;
            for lo in (0..keys).step_by(1 << 20) {
                let hi = (lo + block).min(keys);
                let key = |i| {
                    if order == "striped" {
                        (i % block) * (keys / block) + lo / block
                    } else {
                        i
                    }
                };
                let column = |scale| {
                    corgi::build(|h| h.i64((lo..hi).map(|i| key(i) as i64 * scale).collect()))
                        .unwrap()
                };
                let rows = Updates {
                    keys: column(1i64),
                    vals: column(3i64),
                    diffs: vec![1; (hi - lo) as usize],
                };
                server.feed_columns("p", &0.into(), rows, t).unwrap();
                let next = Antichain::from_elem(host_time(t + 1));
                for input in [0, 1] {
                    server.seal("p", &input.into(), &next).unwrap();
                }
                server.spin(worker);
                server.trim("p::matches", Some(&host_time(t))).unwrap();
                t += 1;
            }
            server.seal("p", &0.into(), &Antichain::new()).unwrap();
            let build = start.elapsed();
            let mut seed = 0x123456789abcdefu64;
            let mut prior = Vec::new();
            let mut warm = Vec::new();
            let mut before = stats();
            let mut samples = Vec::new();
            for epoch in 0..epochs + 5 {
                let mut next = || {
                    seed ^= seed << 13;
                    seed ^= seed >> 7;
                    seed ^= seed << 17;
                    seed % keys
                };
                let base = next();
                let current: Vec<u64> = (0..count)
                    .map(|i| {
                        if pattern == "clustered" {
                            (base + i) % keys
                        } else {
                            next()
                        }
                    })
                    .collect();
                let rows = Updates {
                    keys: corgi::build(|h| {
                        h.i64(current.iter().chain(&prior).map(|k| *k as i64).collect())
                    })
                    .unwrap(),
                    vals: corgi::build(|h| h.unit(current.len() + prior.len())).unwrap(),
                    diffs: std::iter::repeat_n(1, current.len())
                        .chain(std::iter::repeat_n(-1, prior.len()))
                        .collect(),
                };
                let start = Instant::now();
                server.feed_columns("p", &1.into(), rows, t).unwrap();
                server
                    .seal("p", &1.into(), &Antichain::from_elem(host_time(t + 1)))
                    .unwrap();
                let output = server
                    .snapshot_as_of(worker, "p::matches", &host_time(t))
                    .unwrap();
                let us = start.elapsed().as_secs_f64() * 1e6;
                let mut expected = std::collections::BTreeMap::new();
                for k in &current {
                    *expected
                        .entry((k.to_string(), (3 * k).to_string()))
                        .or_insert(0i64) += 1;
                }
                let mut actual = output.rows();
                actual.sort();
                assert_eq!(
                    actual,
                    expected
                        .into_iter()
                        .map(|((k, v), d)| (k, v, d))
                        .collect::<Vec<_>>()
                );
                server.trim("p::matches", Some(&host_time(t))).unwrap();
                prior = current;
                t += 1;
                if epoch < 5 {
                    warm.push(us);
                } else {
                    samples.push(us);
                }
                if epoch == 4 {
                    before = stats();
                }
            }
            // Outside the timed section. This is retained process RSS after the
            // final probe, including heap space the allocator has not returned.
            let rss = std::process::Command::new("ps")
                .args(["-o", "rss=", "-p", &std::process::id().to_string()])
                .output()
                .unwrap();
            assert!(rss.status.success());
            println!("RSS {}", String::from_utf8(rss.stdout).unwrap().trim());
            let end = stats();
            println!(
                "BYTES {} {} {} {} {} {} {}",
                end.resident,
                end.scratch,
                end.peak_scratch,
                end.write_bytes,
                end.read_bytes - before.read_bytes,
                end.reads - before.reads,
                end.index_bytes
            );
            samples.sort_by(f64::total_cmp);
            println!(
                "TIME {:.2} {:.2} {:.2} {:.2} {:.2}",
                build.as_secs_f64() * 1000.,
                warm[0],
                samples[epochs / 2],
                samples[(epochs * 95).div_ceil(100) - 1],
                samples[epochs - 1]
            );
        };
        if let Some(p) = &pager {
            p.enter(run)
        } else {
            run()
        }
    });
}

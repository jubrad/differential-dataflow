//! Compare a live arrangement under different sealed-chunk budgets.
//! Run with --release --test chunk_paging -- --ignored --nocapture.
use interactive::{
    lower, parse,
    server::{host_time, Server},
};
use std::time::Instant;
use timely::progress::Antichain;

#[test]
#[ignore = "local performance experiment"]
fn probe_arrangement() {
    // Build 262144 keys once, then replace the probe set at each frontier.
    let keys = 1 << 18;
    let dimension = (0..keys)
        .map(|k| format!("{k} val={}", k * 3))
        .collect::<Vec<_>>()
        .join("\n");
    let probe = move |t: u64| (0..64).map(move |i| (t * 137 + i * 283) % keys);
    let inputs: Vec<_> = (0..12)
        .map(|t| {
            let mut rows: Vec<_> = probe(t).map(|k| k.to_string()).collect();
            if t > 0 {
                rows.extend(probe(t - 1).map(|k| format!("{k} diff=-1")));
            }
            rows.join("\n")
        })
        .collect();
    timely::execute_directly(move |worker| {
        let src = r#"
            let dim = input 0 : (int, int);
            let probe = input 1 : (int, ());
            output "matches" = probe | join(dim, (k, ((), v)) -> (k, v));
        "#;
        let mut program = lower::lower_tree(parse::pipe::parse(src));
        interactive::passes::optimize(&mut program);
        let mut run = || {
            let mut server = Server::new();
            server.install(worker, "p", &program).unwrap();
            server.feed("p", &0.into(), &dimension, 0).unwrap();
            server.seal("p", &0.into(), &Antichain::new()).unwrap();
            let start = Instant::now();
            for (t, rows) in inputs.iter().enumerate() {
                let t = t as u64;
                server.feed("p", &1.into(), rows, t).unwrap();
                server
                    .seal("p", &1.into(), &Antichain::from_elem(host_time(t + 1)))
                    .unwrap();
                let mut actual = server
                    .snapshot_as_of(worker, "p::matches", &host_time(t))
                    .unwrap()
                    .rows();
                let mut expected: Vec<_> = probe(t)
                    .map(|k| (k.to_string(), (k * 3).to_string(), 1))
                    .collect();
                actual.sort();
                expected.sort();
                assert_eq!(actual, expected);
                server.trim("p::matches", Some(&host_time(t))).unwrap();
            }
            start.elapsed().as_secs_f64() * 1000.
        };
        #[cfg(feature = "chunk-paging")]
        let budgets = [None, Some(64 << 20), Some(1 << 20)];
        #[cfg(not(feature = "chunk-paging"))]
        let budgets = [None::<usize>];
        let mut samples = vec![Vec::new(); budgets.len()];
        for round in 0..10 {
            for i in 0..budgets.len() {
                let index = (i + round) % budgets.len();
                #[cfg(feature = "chunk-paging")]
                if let Some(bytes) = budgets[index] {
                    let pager = interactive::runtime::chunk::paging::Pager::new(
                        std::env::temp_dir(),
                        bytes,
                    );
                    let time = pager.enter(&mut run);
                    let stats = pager.stats();
                    if round == 9 {
                        eprintln!("budget {bytes}, {stats:?}");
                    }
                    if bytes >= 64 << 20 {
                        assert_eq!(stats.writes, 0);
                    } else {
                        assert!(stats.reads > 0);
                    }
                    if round > 0 {
                        samples[index].push(time);
                    }
                    continue;
                }
                let time = run();
                if round > 0 {
                    samples[index].push(time);
                }
            }
        }
        for (budget, mut values) in budgets.into_iter().zip(samples) {
            values.sort_by(f64::total_cmp);
            eprintln!(
                "budget {budget:?}, median {:.2} ms, samples {values:?}",
                values[4]
            );
        }
    });
}

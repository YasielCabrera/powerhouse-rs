//! The limits of a host that cannot measure the time.
use ph_quickjs::{Budget, Failure, Limits, Session, system_random};
use std::time::Instant;

fn session(body: &str) -> Session {
    let bundle =
        format!("globalThis.PowerhouseCodeFirst = {{descriptions: '[]', call(line) {{ {body} }}}}");
    let limits = Limits {
        budget: Budget::Work(20_000_000),
        heap_bytes: 32 * 1024 * 1024,
        stack_bytes: ph_quickjs::STACK,
    };
    let (session, descriptions) = Session::start(&bundle, limits, system_random).unwrap();
    assert_eq!(descriptions, "[]");
    session
}

#[test]
fn every_endless_loop_ends() {
    for body in [
        "for (;;);",
        "const f = (n) => n < 2 ? n : f(n - 1) + f(n - 2); f(60)",
        "for (;;) try { for (;;); } catch {}",
        "/^(a+)+$/.test('a'.repeat(40) + 'b')",
        "for (;;) JSON.parse(JSON.stringify({a: 'x'.repeat(50)}))",
        // The engine would ask only after 10,000 of these.
        "const s = 'x'.repeat(1e6); for (;;) (s + 'y').toUpperCase()",
        "const s = 'x'.repeat(1e6); for (;;) try { (s + 'y').toUpperCase() } catch {}",
    ] {
        let started = Instant::now();
        let answer = session(body).call("{}", 0.0);
        assert_eq!(answer, Err(Failure::Interrupted), "{body}");
        // One of them needed 30 seconds before allocations counted.
        println!("{:?} {body}", started.elapsed());
    }
}

#[test]
fn the_work_is_counted_for_each_call() {
    let session = session("for (let i = 0; i < 1e6; i++); return line + 'x'.repeat(1e6).length");
    for call in 0..50 {
        let answer = session.call(&call.to_string(), 0.0);
        assert_eq!(answer, Ok(format!("{call}1000000")));
    }
}

#[test]
fn a_full_heap_and_a_full_stack_are_different() {
    let full = session("const all = []; for (;;) try { all.push('x'.repeat(1e5) + 1) } catch {}");
    assert_eq!(full.call("{}", 0.0), Err(Failure::OutOfMemory));
    // JavaScript can catch this one, and the engine goes on.
    let deep = session(
        "const f = () => f() + 1; try { f() } catch (error) { return `${error.name} ${line}` }",
    );
    for call in ["one", "two"] {
        let answer = deep.call(call, 0.0);
        assert_eq!(answer, Ok(format!("RangeError {call}")));
    }
}

#[test]
fn the_clock_stands_at_the_time_of_the_call() {
    let session = session(
        "const now = Date.now(); for (let i = 0; i < 1e6; i++); return JSON.stringify([now, Date.now(), new Date()])",
    );
    let answer = session.call("{}", 1e12).unwrap();
    let expected = r#"[1000000000000,1000000000000,"2001-09-09T01:46:40.000Z"]"#;
    assert_eq!(answer, expected);
}

/// Several calls can share the budget of one, with a clock and without.
#[test]
fn calls_can_share_a_budget() {
    let bundle = "globalThis.PowerhouseCodeFirst = {descriptions: '[]',
        call(rounds) { let n = Number(rounds); while (n--); return rounds; }}";
    for budget in [
        Budget::Work(4_000_000),
        Budget::Time(std::time::Duration::from_millis(200)),
    ] {
        let limits = Limits {
            budget,
            heap_bytes: 32 * 1024 * 1024,
            stack_bytes: ph_quickjs::STACK,
        };
        let session = || Session::start(bundle, limits, system_random).unwrap().0;
        let shared = session();
        let mut left = 1.0;
        let mut calls = 0;
        let end = loop {
            let before = left;
            if let Err(end) = shared.call_within("500000", 0.0, &mut left) {
                break end;
            }
            assert!(left < before, "{left}");
            calls += 1;
            assert!(calls < 1000, "{budget:?}");
        };
        assert_eq!(end, Failure::Interrupted);
        if matches!(budget, Budget::Work(_)) {
            assert!((6..9).contains(&calls), "{calls}");
        }
        // Each call has a budget of its own again.
        let own = session();
        for _ in 0..3 {
            own.call("1000", 0.0).unwrap();
        }
    }
}

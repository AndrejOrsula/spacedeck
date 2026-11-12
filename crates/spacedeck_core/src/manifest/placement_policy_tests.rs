use super::{DISK_PATHS_BUDGET, Manifest, ManifestError, Prefer, Weekday, Window};

fn document(keys: &str, gang: bool) -> Manifest {
    Manifest::from_toml(&format!(
        "[manifest]\nname = 'policy'\non = '@all'\n{}\n{keys}\n[job]\ncommand = ['true']\n",
        if gang {
            "kind = 'gang'\nworkers = 1"
        } else {
            ""
        }
    ))
    .unwrap()
}

#[test]
fn size_units_and_invalid_sizes_are_checked() {
    for (raw, kib) in [
        ("0", 0),
        ("1", 1),
        ("1024", 1),
        ("1025", 2),
        ("1K", 1),
        ("2M", 2048),
        ("500G", 524_288_000),
        ("1T", 1_073_741_824),
        ("18446744073709551615", 18_014_398_509_481_984),
    ] {
        assert_eq!(super::parse_size_kib(raw), Some(kib), "{raw}");
    }
    for raw in [
        "",
        "G",
        "-1",
        "+1",
        "1g",
        "1GB",
        "1.5G",
        " 1K",
        "1 K",
        "18446744073709551616",
        "18446744073709551615K",
    ] {
        assert_eq!(super::parse_size_kib(raw), None, "{raw}");
    }
}

#[test]
fn memory_max_uses_exact_binary_bytes_and_rejects_invalid_values() {
    assert_eq!(super::parse_size_bytes("1"), Some(1));
    assert_eq!(super::parse_size_bytes("2K"), Some(2 * 1024));
    assert_eq!(super::parse_size_bytes("3M"), Some(3 * 1024 * 1024));
    assert_eq!(super::parse_size_bytes("4G"), Some(4 * 1024 * 1024 * 1024));
    assert_eq!(super::parse_size_bytes("5T"), Some(5 * 1024u64.pow(4)));
    assert_eq!(super::parse_size_bytes("18446744073709551616"), None);
    assert_eq!(super::parse_size_bytes("18446744073709551615K"), None);
    assert_eq!(super::parse_size_bytes("1.5G"), None);

    let manifest = document("memory_max = '3G'", false);
    manifest.validate().unwrap();
    assert_eq!(
        manifest.manifest.memory_max_bytes(),
        Some(3 * 1024 * 1024 * 1024)
    );
    assert!(document("memory_max = 'bad'", false).validate().is_err());
    assert!(
        Manifest::from_toml(
            "[manifest]\nname = 'policy'\non = '@all'\nmemory_mxa = '1G'\n[job]\ncommand = ['true']"
        )
        .is_err()
    );
    document("memory_max = '1G'", true).validate().unwrap();
}

#[test]
fn placement_disk_paths_follow_the_job_cwd_only_when_disk_matters() {
    let paths = |keys: &str, cwd: Option<&str>| {
        let cwd = cwd.map_or_else(String::new, |cwd| format!("cwd = '{cwd}'\n"));
        Manifest::from_toml(&format!(
                "[manifest]\nname = 'disk'\non = '@all'\n{keys}\n[matrix]\nrepo = ['a']\n[job]\n{cwd}command = ['true']\n"
            ))
            .unwrap()
            .placement_disk_paths()
    };
    assert!(paths("", Some("/scratch")).is_empty());
    assert!(paths("prefer = 'least-loaded'", None).is_empty());
    assert_eq!(paths("min_disk_avail = '1G'", None), ["~"]);
    assert_eq!(
        paths("prefer = 'most-disk'", Some("/scratch/run")),
        ["/scratch/run"]
    );
    let floor = "min_disk_avail = '1G'";
    assert_eq!(paths(floor, Some("~/projects/{repo}")), ["~/projects"]);
    assert_eq!(paths(floor, Some("~/{repo}")), ["~"]);
    assert_eq!(paths(floor, Some("/{repo}/x")), ["/"]);
    assert_eq!(paths(floor, Some("{repo}")), ["."]);
    assert_eq!(paths(floor, Some("runs/{repo}")), ["runs"]);
    // Escaped braces are literal, as rendering makes them.
    assert_eq!(
        paths(floor, Some("/scratch/{{literal}}/run")),
        ["/scratch/{literal}/run"]
    );
    assert_eq!(paths(floor, Some("/s/{{x}}/{repo}/y")), ["/s/{x}"]);
}

#[test]
fn a_cwd_axis_that_can_leave_its_directory_is_measured_at_each_value() {
    let paths = |dest: &str, cwd: &str| {
        Manifest::from_toml(&format!(
            "[manifest]\nname = 'disk'\non = '@all'\nmin_disk_avail = '1G'\n\
                 [matrix]\ndest = {dest}\nrepo = ['a', 'b']\n\
                 [job]\ncwd = '{cwd}'\ncommand = ['true']\n"
        ))
        .unwrap()
        .placement_disk_paths()
    };
    let mounts = "['/lowspace', '/bigdisk', '/lowspace']";
    assert_eq!(
        paths(mounts, "{dest}/work"),
        ["/bigdisk/work", "/lowspace/work"]
    );
    // Each value is measured up to the next variable, as a literal
    // prefix is.
    assert_eq!(
        paths(mounts, "{dest}/work/{repo}"),
        ["/bigdisk/work", "/lowspace/work"]
    );
    assert_eq!(paths(mounts, "{dest}"), ["/bigdisk", "/lowspace"]);
    // A job whose value only descends is measured above it.
    assert_eq!(paths("['~/runs', 'local']", "{dest}"), [".", "~/runs"]);
    // A value is not a template: its braces stay as written.
    assert_eq!(paths("['/s/{x}']", "{dest}/w"), ["/s/{x}/w"]);
    // An empty value roots the rest at `/`; `..` leaves the login
    // directory upwards.
    assert_eq!(paths("['', 'x']", "{dest}/work"), [".", "/work"]);
    assert_eq!(paths("['..', 'x']", "{dest}/work"), [".", "../work"]);
    // Plain names keep every job in one directory: the login directory.
    assert_eq!(paths("['x', 'y', '.']", "{dest}/work"), ["."]);
    assert_eq!(paths(mounts, "{repo}/work"), ["."]);
    // A builtin's value is not known before launch.
    assert_eq!(paths(mounts, "{host}/work"), ["."]);
    // Past a literal directory, `..` still climbs out of it, while an
    // absolute value only descends into it.
    assert_eq!(
        paths("['..', 'x']", "/data/{dest}/w"),
        ["/data", "/data/../w"]
    );
    assert_eq!(
        paths("['x/../..', 'y']", "/data/{dest}"),
        ["/data", "/data/x/../.."]
    );
    assert_eq!(paths(mounts, "/data/{dest}"), ["/data"]);
    // A relative path at the start only descends from the login
    // directory.
    assert_eq!(paths("['a/b', 'c']", "{dest}/w"), ["."]);
    // Right after another variable an absolute value only descends.
    assert_eq!(paths("['/abs']", "{repo}{dest}"), ["."]);
    // An axis before the climb is rendered with it, at every
    // combination.
    assert_eq!(
        paths("['..', 'x']", "/data/{repo}/{dest}"),
        ["/data", "/data/a/..", "/data/b/.."]
    );
    // A literal `..` climbs too, so the axes before it are rendered.
    assert_eq!(
        paths(mounts, "/data/{repo}/../x"),
        ["/data/a/../x", "/data/b/../x"]
    );
    assert_eq!(paths(mounts, "/data/{repo}/..x"), ["/data"]);
    // A builtin after the last climb is cut, as an axis is.
    assert_eq!(
        paths("['..', 'x']", "/data/{dest}/{host}"),
        ["/data", "/data/.."]
    );
    assert_eq!(paths("['x', 'y']", "/data/{dest}/w"), ["/data"]);
    // A `..` can form where a value meets literal text or another value.
    assert_eq!(paths("['.', 'y']", "/data/.{dest}"), ["/data", "/data/.."]);
    assert_eq!(paths("['', 'y']", "/data/..{dest}"), ["/data", "/data/.."]);
    assert_eq!(
        paths("['.', 'y']", "/data/{dest}{dest}/w"),
        ["/data", "/data/../w"]
    );
    // `~` and a value name another account's home.
    assert_eq!(paths("['root']", "~{dest}/w"), ["~root/w"]);
    // `[job] tag` stands in for `{tag}`, as rendering substitutes it;
    // without one, `{tag}` is the job id.
    let tagged = |tag: &str| {
        Manifest::from_toml(&format!(
            "[manifest]\nname = 'disk'\non = '@all'\nmin_disk_avail = '1G'\n\
                 [matrix]\ndest = ['..', 'x']\n\
                 [job]\n{tag}cwd = '/data/{{tag}}/w'\ncommand = ['true']\n"
        ))
        .unwrap()
    };
    let with_tag = tagged("tag = 'run-{dest}/{dest}'\n");
    with_tag.validate().unwrap();
    assert_eq!(
        with_tag.placement_disk_paths(),
        ["/data", "/data/run-../../w"]
    );
    assert_eq!(tagged("").placement_disk_paths(), ["/data"]);
}

#[test]
fn disk_paths_a_policy_cannot_measure_are_refused() {
    let manifest = |keys: &str, count: usize| {
        let values = (0..count)
            .map(|i| format!("'/{i:0>200}'"))
            .collect::<Vec<_>>()
            .join(", ");
        Manifest::from_toml(&format!(
            "[manifest]\nname = 'disk'\non = '@all'\n{keys}\n\
                 [matrix]\ndest = [{values}]\n[job]\ncwd = '{{dest}}'\ncommand = ['true']\n"
        ))
        .unwrap()
    };
    // Each directory's line costs 217 bytes: 64 fit in 16 KiB, 128 do not.
    assert_eq!(super::disk_line_bytes(&format!("/{:0>200}", 0)), 217);
    let fits = manifest("min_disk_avail = '1G'", 64);
    fits.validate().unwrap();
    assert_eq!(fits.placement_disk_paths().len(), 64);
    let over = manifest("prefer = 'most-disk'", 128);
    assert!(matches!(
        over.validate(),
        Err(ManifestError::DiskPathsTooLarge {
            limit: DISK_PATHS_BUDGET,
            ..
        })
    ));
    // Unvalidated, it is measured above its first variable.
    assert_eq!(over.placement_disk_paths(), ["."]);
    // Without a disk policy nothing is measured, so nothing is refused.
    manifest("", 128).validate().unwrap();
    // A builtin's value is not known before launch, so a climb past one
    // cannot be measured; unvalidated, the cwd is measured above its
    // first variable.
    let past = |cwd: &str| {
        Manifest::from_toml(&format!(
            "[manifest]\nname = 'disk'\non = '@all'\nmin_disk_avail = '1G'\n\
                 [matrix]\ndest = ['..', 'x']\n[job]\ncwd = '{cwd}'\ncommand = ['true']\n"
        ))
        .unwrap()
    };
    for cwd in ["/data/{host}/{dest}", "/data/{job_id}/../x", "{tag}/{dest}"] {
        assert!(
            matches!(
                past(cwd).validate(),
                Err(ManifestError::CwdClimbsPastBuiltin { .. })
            ),
            "{cwd}"
        );
    }
    assert_eq!(
        past("/data/{host}/{dest}").placement_disk_paths(),
        ["/data"]
    );
    past("/data/{dest}/{host}").validate().unwrap();
    // Repeats are charged too, so a huge matrix of one directory stops
    // the walk rather than running through every combination.
    let repeated = Manifest::from_toml(&format!(
        "[manifest]\nname = 'disk'\non = '@all'\nmin_disk_avail = '1G'\n\
             [matrix]\na = [{list}]\nb = [{list}]\nc = ['..']\n\
             [job]\ncwd = '{{a}}/{{b}}/{{c}}'\ncommand = ['true']\n",
        list = vec!["'x'"; 1000].join(", ")
    ))
    .unwrap();
    assert!(matches!(
        repeated.validate(),
        Err(ManifestError::DiskPathsTooLarge { .. })
    ));
}

#[test]
fn policy_keys_parse_validate_and_gangs_refuse_each() {
    let keys = [
        (
            "window",
            "window = { tz = 'Europe/Paris', open = '22:00', close = '06:00' }",
        ),
        ("min_disk_avail", "min_disk_avail = '500G'"),
        ("unattended", "unattended = { idle_hours = 24 }"),
        ("prefer", "prefer = 'most-disk'"),
    ];
    let manifest = document(
        &keys
            .iter()
            .map(|(_, key)| *key)
            .collect::<Vec<_>>()
            .join("\n"),
        false,
    );
    manifest.validate().unwrap();
    assert_eq!(manifest.manifest.min_disk_kib(), Some(524_288_000));
    assert!(manifest.manifest.policy().is_active());
    assert_eq!(manifest.manifest.prefer, Some(Prefer::MostDisk));
    assert_eq!(Prefer::MostDisk.to_string(), "most-disk");
    for (key, source) in keys {
        assert!(
            matches!(document(source, true).validate(), Err(ManifestError::UnimplementedKey { key: actual, .. }) if actual == key)
        );
    }
    assert!(!document("", false).manifest.policy().is_active());
}

#[test]
fn policy_validation_refuses_bad_edges_sizes_and_timezones() {
    for (open, close, tz) in [
        ("22:00", "22:00", "UTC"),
        ("24:00", "06:00", "UTC"),
        ("2:00", "06:00", "UTC"),
        ("22:60", "06:00", "UTC"),
        ("22:00", "06:00", " "),
    ] {
        assert!(
            document(
                &format!("window = {{ tz = '{tz}', open = '{open}', close = '{close}' }}"),
                false
            )
            .validate()
            .is_err()
        );
    }
    assert!(
        document("min_disk_avail = 'bad'", false)
            .validate()
            .is_err()
    );
    #[cfg(feature = "system")]
    assert!(
        document(
            "window = { tz = 'No/Such_Zone', open = '22:00', close = '06:00' }",
            false
        )
        .validate()
        .is_err()
    );
}

#[cfg(feature = "system")]
fn window(open: &str, close: &str) -> Window {
    Window {
        tz: "Europe/Paris".to_owned(),
        open: open.to_owned(),
        close: close.to_owned(),
        all_day: Vec::new(),
    }
}

#[cfg(feature = "system")]
#[test]
fn window_edges_midnight_and_both_dst_transitions() {
    let night = window("22:00", "06:00");
    for (timestamp, inside) in [
        ("2026-10-18T19:59:59Z", false),
        ("2026-10-18T20:00:00Z", true),
        ("2026-10-19T00:00:00Z", true),
        ("2026-10-19T03:59:59Z", true),
        ("2026-10-19T04:00:00Z", false),
        ("2026-10-25T00:59:59Z", true),
        ("2026-10-25T01:00:00Z", true),
        ("2026-10-25T04:59:59Z", true),
        ("2026-10-25T05:00:00Z", false),
        ("2026-03-29T00:59:59Z", true),
        ("2026-03-29T01:00:00Z", true),
        ("2026-03-29T03:59:59Z", true),
        ("2026-03-29T04:00:00Z", false),
    ] {
        assert_eq!(
            night.contains(timestamp.parse().unwrap()).unwrap(),
            inside,
            "{timestamp}"
        );
    }
    let day = window("08:00", "17:00");
    for (timestamp, inside) in [
        ("2026-10-18T06:00Z", true),
        ("2026-10-18T14:59:59Z", true),
        ("2026-10-18T15:00Z", false),
    ] {
        assert_eq!(day.contains(timestamp.parse().unwrap()).unwrap(), inside);
    }
}

#[cfg(feature = "system")]
#[test]
fn next_open_uses_civil_days_and_dst_transitions() {
    for (now, expected) in [
        ("2026-10-18T12:00Z", "2026-10-18T20:00Z"),
        ("2026-10-18T20:00Z", "2026-10-18T20:00Z"),
        ("2026-10-18T21:00Z", "2026-10-19T20:00Z"),
        ("2026-10-24T21:00Z", "2026-10-25T21:00Z"),
        ("2026-03-28T22:00Z", "2026-03-29T20:00Z"),
    ] {
        assert_eq!(
            window("22:00", "06:00")
                .next_open(now.parse().unwrap())
                .unwrap()
                .timestamp(),
            expected.parse::<jiff::Timestamp>().unwrap()
        );
    }
    let repeated = window("02:30", "02:45");
    assert_eq!(
        repeated
            .next_open("2026-10-25T00:50Z".parse().unwrap())
            .unwrap()
            .timestamp(),
        "2026-10-25T01:30Z".parse::<jiff::Timestamp>().unwrap()
    );
    let skipped = window("02:10", "02:50");
    assert_eq!(
        skipped
            .next_open("2026-03-29T00:00Z".parse().unwrap())
            .unwrap()
            .timestamp(),
        "2026-03-30T00:10Z".parse::<jiff::Timestamp>().unwrap()
    );
    let edge = window("02:30", "06:00");
    assert_eq!(
        edge.next_open("2026-10-25T00:00Z".parse().unwrap())
            .unwrap()
            .timestamp(),
        "2026-10-25T00:30Z".parse::<jiff::Timestamp>().unwrap()
    );
    assert_eq!(
        edge.next_open("2026-03-29T00:00Z".parse().unwrap())
            .unwrap()
            .timestamp(),
        "2026-03-29T01:00Z".parse::<jiff::Timestamp>().unwrap()
    );
}

#[test]
fn whole_weekdays_validate_and_round_trip_without_changing_empty_windows() {
    let old = r#"{"tz":"Europe/Paris","open":"18:00","close":"10:00"}"#;
    let empty: Window = serde_json::from_str(old).unwrap();
    assert!(empty.all_day.is_empty());
    assert_eq!(serde_json::to_string(&empty).unwrap(), old);
    assert_eq!(
        toml::from_str::<Window>(&toml::to_string(&empty).unwrap()).unwrap(),
        empty
    );
    assert!(!toml::to_string(&empty).unwrap().contains("all_day"));
    let explicit_empty: Window =
        serde_json::from_str(&old.replace('}', r#", "all_day": []}"#)).unwrap();
    assert_eq!(explicit_empty, empty);

    let mut weekend = empty;
    weekend.all_day = vec![Weekday::Sat, Weekday::Sun];
    assert!(weekend.validate().is_ok());
    assert_eq!(
        serde_json::from_str::<Window>(&serde_json::to_string(&weekend).unwrap()).unwrap(),
        weekend
    );
    assert_eq!(
        toml::from_str::<Window>(&toml::to_string(&weekend).unwrap()).unwrap(),
        weekend
    );
    assert!(document(
        "window = { tz = 'Europe/Paris', open = '18:00', close = '10:00', all_day = ['sat', 'sun'] }", false
    ).validate().is_ok());
    weekend.all_day.push(Weekday::Sat);
    assert_eq!(weekend.validate().unwrap_err(), "all_day names sat twice");
    assert!(
        document(
            "window = { tz = 'UTC', open = '18:00', close = '10:00', all_day = ['sat', 'sat'] }",
            false
        )
        .validate()
        .is_err()
    );
}

#[cfg(feature = "system")]
#[test]
fn discovery_window_is_continuous_from_friday_evening_to_monday_morning() {
    let mut fieldnode = window("18:00", "10:00");
    fieldnode.all_day = vec![Weekday::Sat, Weekday::Sun];
    for (now, inside) in [
        ("2026-11-06T17:59:00+01:00", false),
        ("2026-11-06T18:00:00+01:00", true),
        ("2026-11-07T13:00:00+01:00", true),
        ("2026-11-08T13:00:00+01:00", true),
        ("2026-11-09T09:59:00+01:00", true),
        ("2026-11-09T10:00:00+01:00", false),
        // The 25-hour Sunday when Paris returns to standard time.
        ("2026-10-25T00:00:00+02:00", true),
        ("2026-10-25T02:30:00+02:00", true),
        ("2026-10-25T02:30:00+01:00", true),
        ("2026-10-25T13:00:00+01:00", true),
        ("2026-10-25T23:59:59+01:00", true),
        ("2026-10-26T10:00:00+01:00", false),
    ] {
        assert_eq!(
            fieldnode.contains(now.parse().unwrap()).unwrap(),
            inside,
            "{now}"
        );
    }
    for (now, expected) in [
        ("2026-11-09T10:00:00+01:00", "2026-11-09T18:00:00+01:00"),
        ("2026-11-06T12:00:00+01:00", "2026-11-06T18:00:00+01:00"),
        ("2026-11-07T13:00:00+01:00", "2026-11-07T13:00:00+01:00"),
    ] {
        assert_eq!(
            fieldnode
                .next_open(now.parse().unwrap())
                .unwrap()
                .timestamp(),
            expected.parse::<jiff::Timestamp>().unwrap()
        );
    }
    for (now, expected) in [
        ("2026-11-06T18:00:00+01:00", "2026-11-09T10:00:00+01:00"),
        ("2026-11-07T13:00:00+01:00", "2026-11-09T10:00:00+01:00"),
        ("2026-10-24T13:00:00+02:00", "2026-10-26T10:00:00+01:00"),
        ("2026-03-28T13:00:00+01:00", "2026-03-30T10:00:00+02:00"),
    ] {
        assert_eq!(
            fieldnode
                .next_close(now.parse().unwrap())
                .unwrap()
                .unwrap()
                .timestamp(),
            expected.parse::<jiff::Timestamp>().unwrap()
        );
    }
    assert_eq!(
        fieldnode
            .verdict("2026-11-07T13:00:00+01:00".parse().unwrap())
            .unwrap(),
        "open until 10:00 (2026-11-09T10:00+01:00)"
    );
    let daily = window("18:00", "10:00");
    assert!(
        !daily
            .contains("2026-11-07T13:00:00+01:00".parse().unwrap())
            .unwrap()
    );
    assert_eq!(
        daily
            .verdict("2026-11-07T19:00:00+01:00".parse().unwrap())
            .unwrap(),
        "open until 10:00"
    );
}

#[cfg(feature = "system")]
#[test]
fn whole_weekdays_open_and_close_at_civil_day_boundaries() {
    let mut day = window("08:00", "17:00");
    day.all_day = vec![Weekday::Sun];
    for (now, expected) in [
        ("2026-10-24T17:00:00+02:00", "2026-10-25T00:00:00+02:00"),
        ("2026-03-28T17:00:00+01:00", "2026-03-29T00:00:00+01:00"),
    ] {
        let next = day.next_open(now.parse().unwrap()).unwrap();
        assert_eq!(
            next.timestamp(),
            expected.parse::<jiff::Timestamp>().unwrap()
        );
        let verdict = day.verdict(now.parse().unwrap()).unwrap();
        assert!(verdict.contains("opens 00:00"), "{verdict}");
    }
    for (now, expected) in [
        ("2026-10-25T00:00:00+02:00", "2026-10-26T00:00:00+01:00"),
        ("2026-03-29T00:00:00+01:00", "2026-03-30T00:00:00+02:00"),
    ] {
        assert_eq!(
            day.next_close(now.parse().unwrap())
                .unwrap()
                .unwrap()
                .timestamp(),
            expected.parse::<jiff::Timestamp>().unwrap()
        );
        assert!(!day.contains(expected.parse().unwrap()).unwrap());
    }
    // A zone whose spring DST transition skips midnight.
    day.tz = "America/Sao_Paulo".to_owned();
    assert_eq!(
        day.next_open("2015-10-17T17:00:00-03:00".parse().unwrap())
            .unwrap()
            .timestamp(),
        "2015-10-18T01:00:00-02:00"
            .parse::<jiff::Timestamp>()
            .unwrap()
    );
    day.all_day = vec![
        Weekday::Mon,
        Weekday::Tue,
        Weekday::Wed,
        Weekday::Thu,
        Weekday::Fri,
        Weekday::Sat,
        Weekday::Sun,
    ];
    let now = "2026-11-07T13:00Z".parse().unwrap();
    assert!(day.next_close(now).unwrap().is_none());
    assert_eq!(day.next_open(now).unwrap().timestamp(), now);
    assert_eq!(day.verdict(now).unwrap(), "always open");
}

#[cfg(feature = "system")]
#[test]
fn a_whole_weekday_spans_a_repeated_local_midnight() {
    // Cuba leaves DST at 01:00 daylight time, back to 00:00: Sunday
    // 2026-11-01 has two midnights (04:00Z and 05:00Z) and lasts 25 hours.
    let ts = |text: &str| text.parse::<jiff::Timestamp>().unwrap();
    let mut day = window("08:00", "17:00");
    day.tz = "America/Havana".to_owned();
    day.all_day = vec![Weekday::Sun];
    // Sunday opens at its first midnight and stays open through the second.
    assert_eq!(
        day.next_open(ts("2026-10-31T21:00Z")).unwrap().timestamp(),
        ts("2026-11-01T04:00Z")
    );
    for inside in [
        "2026-11-01T04:30Z",
        "2026-11-01T05:00Z",
        "2026-11-01T05:30Z",
    ] {
        assert!(day.contains(ts(inside)).unwrap(), "{inside}");
    }
    // It closes at Monday's midnight, not at the repeated one.
    assert_eq!(
        day.next_close(ts("2026-11-01T04:00Z"))
            .unwrap()
            .unwrap()
            .timestamp(),
        ts("2026-11-02T05:00Z")
    );
    // Saturday ends at Sunday's first midnight and does not reopen at the
    // second, although the wall clock reads 00:00 twice.
    day.all_day = vec![Weekday::Sat];
    assert_eq!(
        day.next_close(ts("2026-10-31T21:00Z"))
            .unwrap()
            .unwrap()
            .timestamp(),
        ts("2026-11-01T04:00Z")
    );
    assert!(!day.contains(ts("2026-11-01T05:30Z")).unwrap());
    assert_eq!(
        day.next_open(ts("2026-11-01T04:00Z")).unwrap().timestamp(),
        ts("2026-11-01T13:00Z"),
        "the next opening is the daily 08:00 (UTC-5), not the second midnight"
    );
}

#[cfg(feature = "system")]
#[test]
fn closing_edges_include_dst_gaps_folds_and_clock_jump_exits() {
    for (open, close, now, expected) in [
        ("01:00", "02:30", "2026-03-29T00:30Z", "2026-03-29T01:00Z"),
        ("02:15", "03:30", "2026-10-25T00:30Z", "2026-10-25T01:00Z"),
        ("01:00", "02:30", "2026-10-25T01:15Z", "2026-10-25T01:30Z"),
    ] {
        let daily = window(open, close);
        assert_eq!(
            daily
                .next_close(now.parse().unwrap())
                .unwrap()
                .unwrap()
                .timestamp(),
            expected.parse::<jiff::Timestamp>().unwrap()
        );
    }
}

//! Made-up OTLP requests. A corpus file is `u32` little-endian length, then that many bytes, repeated.

pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1)
    }
    pub fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }
    pub fn below(&mut self, n: u64) -> u64 {
        (self.next() >> 32) % n
    }
    fn pick<'a>(&mut self, from: &[&'a str]) -> &'a str {
        from[self.below(from.len() as u64) as usize]
    }
}

#[derive(Default)]
struct Msg(Vec<u8>);

impl Msg {
    fn varint(&mut self, mut v: u64) {
        while v >= 0x80 {
            self.0.push(v as u8 | 0x80);
            v >>= 7;
        }
        self.0.push(v as u8);
    }
    fn int(mut self, n: u32, v: u64) -> Self {
        self.varint(u64::from(n) << 3);
        self.varint(v);
        self
    }
    fn fix64(mut self, n: u32, v: u64) -> Self {
        self.varint(u64::from(n) << 3 | 1);
        self.0.extend(v.to_le_bytes());
        self
    }
    fn fix32(mut self, n: u32, v: u32) -> Self {
        self.varint(u64::from(n) << 3 | 5);
        self.0.extend(v.to_le_bytes());
        self
    }
    fn bytes(mut self, n: u32, v: &[u8]) -> Self {
        self.varint(u64::from(n) << 3 | 2);
        self.varint(v.len() as u64);
        self.0.extend(v);
        self
    }
    fn str(self, n: u32, v: &str) -> Self {
        self.bytes(n, v.as_bytes())
    }
    fn msg(self, n: u32, v: Msg) -> Self {
        self.bytes(n, &v.0)
    }
}

fn kv(key: &str, value: Msg) -> Msg {
    Msg::default().str(1, key).msg(2, value)
}
fn s(v: &str) -> Msg {
    Msg::default().str(1, v)
}
fn i(v: i64) -> Msg {
    Msg::default().int(3, v as u64)
}

fn id(r: &mut Rng, n: usize) -> Vec<u8> {
    let mut out: Vec<u8> = (0..n).map(|_| r.next() as u8).collect();
    out[0] |= 1;
    out
}

const NOW: u64 = 1_795_604_408_000_000_000;

fn resource(r: &mut Rng) -> Msg {
    let n = r.below(1_000_000);
    let service = r.pick(&["checkout", "cart", "payments", "search", "frontend"]);
    [
        ("service.name", s(service)),
        ("service.namespace", s("shop")),
        (
            "service.instance.id",
            s(&format!("{service}-7d9f8b6c5d-{n:06}")),
        ),
        ("service.version", s("2.41.0")),
        ("telemetry.sdk.language", s("go")),
        ("telemetry.sdk.name", s("opentelemetry")),
        ("telemetry.sdk.version", s("1.39.0")),
        ("k8s.pod.name", s(&format!("{service}-7d9f8b6c5d-{n:06}"))),
        ("k8s.namespace.name", s("production")),
        (
            "k8s.node.name",
            s("ip-10-0-31-7.eu-central-1.compute.internal"),
        ),
        ("host.arch", s("amd64")),
        ("process.pid", i(n as i64)),
    ]
    .into_iter()
    .fold(Msg::default(), |m, (k, v)| m.msg(1, kv(k, v)))
}

fn request(r: &mut Rng, spans: usize, mut attributes: impl FnMut(&mut Rng) -> Vec<Msg>) -> Vec<u8> {
    let scope = Msg::default()
        .str(1, "go.opentelemetry.io/contrib/net/http")
        .str(2, "0.64.0");
    let resource = resource(r);
    let mut scoped = Msg::default().msg(1, scope);
    for _ in 0..spans {
        let start = NOW + r.below(1 << 31) * 1000;
        let mut span = Msg::default()
            .bytes(1, &id(r, 16))
            .bytes(2, &id(r, 8))
            .bytes(4, &id(r, 8))
            .str(
                5,
                r.pick(&[
                    "GET /cart/{id}",
                    "SELECT orders",
                    "POST /checkout",
                    "redis GET",
                ]),
            )
            .int(6, 1 + r.below(5))
            .fix64(7, start)
            .fix64(8, start + r.below(1 << 28));
        for a in attributes(r) {
            span = span.msg(9, a);
        }
        if r.below(10) == 0 {
            let event = Msg::default()
                .fix64(1, start + 1000)
                .str(2, "exception")
                .msg(
                    3,
                    kv("exception.type", s("java.net.SocketTimeoutException")),
                )
                .msg(
                    3,
                    kv("exception.message", s("Read timed out\n\tat \"pool-3\"")),
                );
            span = span
                .msg(11, event)
                .msg(15, Msg::default().str(2, "timeout").int(3, 2));
        }
        scoped = scoped.msg(2, span.fix32(16, 257));
    }
    Msg::default()
        .msg(1, Msg::default().msg(1, resource).msg(2, scoped))
        .0
}

/// HTTP and database spans, 512 to a request: the OpenTelemetry batch processor's default.
pub fn web(r: &mut Rng) -> Vec<Vec<u8>> {
    let attributes = |r: &mut Rng| {
        vec![
            kv("http.request.method", s(r.pick(&["GET", "POST", "PUT"]))),
            kv("http.route", s("/cart/{id}")),
            kv("url.path", s(&format!("/cart/{}", r.below(1 << 30)))),
            kv(
                "http.response.status_code",
                i([200, 201, 404, 500][r.below(4) as usize]),
            ),
            kv("server.address", s("cart.production.svc.cluster.local")),
            kv("server.port", i(8080)),
            kv("network.protocol.version", s("1.1")),
            kv(
                "user_agent.original",
                s("Mozilla/5.0 (X11; Linux x86_64) Chrome/143.0 Safari/537.36"),
            ),
            kv(
                "client.address",
                s(&format!("10.0.{}.{}", r.below(256), r.below(256))),
            ),
            kv("app.cache.hit", Msg::default().int(2, r.below(2))),
            kv(
                "app.score",
                Msg::default().fix64(4, (r.below(100_000) as f64 / 997.0).to_bits()),
            ),
        ]
    };
    (0..64).map(|_| request(r, 512, attributes)).collect()
}

/// Model calls that carry whole prompts as escaped JSON text.
pub fn genai(r: &mut Rng) -> Vec<Vec<u8>> {
    let prose =
        |r: &mut Rng, len: u64| {
            let mut out = String::from("[{\"role\":\"user\",\"content\":\"");
            while (out.len() as u64) < len {
                out.push_str(r.pick(&[
                "the build fails when ", "we call the function ", "with an empty list ",
                "and the log says ", "\\\"index out of range\\\" ", "\n    ", "naïve café — ",
                "please explain why this happens and how to fix it without changing the interface ",
            ]));
            }
            out + "\"}]"
        };
    let attributes = move |r: &mut Rng| {
        let (input, output) = (4096 + r.below(60_000), 200 + r.below(6000));
        vec![
            kv("gen_ai.operation.name", s("chat")),
            kv("gen_ai.request.model", s("claude-opus-5-6")),
            kv("gen_ai.usage.input_tokens", i(r.below(200_000) as i64)),
            kv("gen_ai.usage.output_tokens", i(r.below(8000) as i64)),
            kv("gen_ai.input.messages", s(&prose(r, input))),
            kv("gen_ai.output.messages", s(&prose(r, output))),
        ]
    };
    (0..64).map(|_| request(r, 16, attributes)).collect()
}

const ODD: &[&str] = &[
    "",
    "a",
    "b",
    "service.name",
    "service.namespace",
    "é",
    "日本語",
    "\"",
    "\\",
    "\u{0}\u{1f}\u{7f}",
    "tab\there",
    "\u{8}\u{c}\r\n",
    "😀",
    "a.b",
    "a",
    "exactly sixteen!",
    "one more than sixteen",
    "thirty-two bytes of plain text..",
    "thirty-three bytes of plain text..",
];

fn odd_value(r: &mut Rng, depth: u32) -> Msg {
    let m = Msg::default();
    match r.below(if depth == 0 { 9 } else { 11 }) {
        0 => m,
        1 | 2 => m.str(1, r.pick(ODD)),
        3 => m.int(2, r.below(3)),
        4 => m.int(3, r.next() >> r.below(64)).int(3, r.next()),
        5 => {
            let special = [
                f64::NAN,
                f64::INFINITY,
                -0.0,
                0.1,
                1e16,
                1e-7,
                5e-324,
                1e300,
                -1.5,
            ];
            m.fix64(4, special[r.below(9) as usize].to_bits())
        }
        6 => m.bytes(7, &r.next().to_le_bytes()[..r.below(9) as usize]),
        7 => m.int(8, r.next()),
        8 => {
            let n = 1000 + r.below(40) as usize;
            m.str(1, &r.pick(&["x", "\n", "é"]).repeat(n))
        }
        9 => (0..r.below(4))
            .fold(Msg::default(), |a, _| a.msg(1, odd_value(r, depth - 1)))
            .wrap(5),
        _ => (0..r.below(5))
            .fold(Msg::default(), |a, _| a.msg(1, odd_kv(r, depth - 1)))
            .wrap(6),
    }
}

impl Msg {
    fn wrap(self, n: u32) -> Msg {
        Msg::default().msg(n, self)
    }
}

fn odd_kv(r: &mut Rng, depth: u32) -> Msg {
    let m = Msg::default();
    match r.below(12) {
        0 => m.str(1, r.pick(ODD)),
        1 => m.msg(2, odd_value(r, depth)).str(1, r.pick(ODD)).int(3, 7),
        _ => m.str(1, r.pick(ODD)).msg(2, odd_value(r, depth)),
    }
}

/// Small strange requests: unsorted and repeated keys, every value kind, spans before their
/// resource, unknown fields, and (one in three) damaged bytes.
pub fn odd(r: &mut Rng, count: usize) -> Vec<Vec<u8>> {
    (0..count)
        .map(|_| {
            let mut request = Msg::default();
            for _ in 0..r.below(3) {
                let mut parts = Vec::new();
                for _ in 0..r.below(3) {
                    let m = (0..r.below(5)).fold(Msg::default(), |m, _| m.msg(1, odd_kv(r, 3)));
                    parts.push(m.int(2, 1).wrap(1));
                }
                for _ in 0..r.below(3) {
                    parts.push(odd_scope(r).wrap(2));
                }
                parts.push(Msg::default().str(3, r.pick(ODD)));
                parts.push(Msg::default().int(99, 5));
                let mut joined = Vec::new();
                while !parts.is_empty() {
                    let at = r.below(parts.len() as u64) as usize;
                    joined.extend(parts.swap_remove(at).0);
                }
                request = request.bytes(1, &joined);
            }
            let mut bytes = request.0;
            if r.below(3) == 0 && !bytes.is_empty() {
                let at = r.below(bytes.len() as u64) as usize;
                match r.below(3) {
                    0 => bytes.truncate(at),
                    1 => bytes[at] = r.next() as u8,
                    _ => bytes[at] ^= 1 << r.below(8),
                }
            }
            bytes
        })
        .collect()
}

/// Wrap records in one resource and scope, as logs and metrics share that shape with spans.
fn export(r: &mut Rng, records: Vec<Msg>) -> Vec<u8> {
    let scope = Msg::default().str(1, "app.logger").str(2, "1.0");
    let scoped = records
        .into_iter()
        .fold(Msg::default().msg(1, scope), |m, record| m.msg(2, record));
    let resource = resource(r);
    Msg::default().msg(1, resource).msg(2, scoped).wrap(1).0
}

fn record_attributes(r: &mut Rng, odd: bool, mut m: Msg, number: u32) -> Msg {
    if odd {
        for _ in 0..r.below(6) {
            m = m.msg(number, odd_kv(r, 3));
        }
        return m;
    }
    let path = format!("/cart/{}", r.below(1 << 30));
    m.msg(number, kv("http.request.method", s("GET")))
        .msg(number, kv("url.path", s(&path)))
        .msg(number, kv("http.response.status_code", i(200)))
        .msg(number, kv("app.region", s("eu-central-1")))
}

pub fn logs(r: &mut Rng, requests: usize, records: usize, odd: bool) -> Vec<Vec<u8>> {
    (0..requests)
        .map(|_| {
            let records = (0..records)
                .map(|_| {
                    let body = match odd {
                        true => odd_value(r, 2),
                        false => s("request finished in 12 ms with \"200 OK\""),
                    };
                    let m = Msg::default()
                        .fix64(1, NOW + r.below(1 << 31))
                        .int(2, 9)
                        .str(3, "INFO")
                        .msg(5, body)
                        .bytes(9, &id(r, 16))
                        .bytes(10, &id(r, 8))
                        .fix64(11, NOW);
                    record_attributes(r, odd, m, 6)
                })
                .collect();
            export(r, records)
        })
        .collect()
}

pub fn metrics(r: &mut Rng, requests: usize, points: usize, odd: bool) -> Vec<Vec<u8>> {
    (0..requests)
        .map(|_| {
            let metrics = (0..points / 8)
                .map(|n| {
                    let data = (0..8).fold(Msg::default(), |m, _| {
                        let p = Msg::default()
                            .fix64(2, NOW)
                            .fix64(3, NOW + r.below(1 << 31));
                        let value = (r.below(1 << 20) as f64 / 7.0).to_bits();
                        let exemplar = Msg::default()
                            .fix64(2, NOW)
                            .fix64(3, value)
                            .bytes(4, &id(r, 8))
                            .bytes(5, &id(r, 16));
                        let p = if n % 3 == 2 {
                            let counts: Vec<u8> =
                                (0..4u64).flat_map(|c| (c * 3).to_le_bytes()).collect();
                            let bounds: Vec<u8> = [0.5f64, 1.0, 2.5]
                                .iter()
                                .flat_map(|b| b.to_le_bytes())
                                .collect();
                            let p = p.fix64(4, 18).fix64(5, value).bytes(6, &counts);
                            record_attributes(r, odd, p.bytes(7, &bounds).msg(8, exemplar), 9)
                        } else {
                            record_attributes(r, odd, p.fix64(4, value).msg(5, exemplar), 7)
                        };
                        m.msg(1, p)
                    });
                    let metric = Msg::default()
                        .str(1, "http.server.request.duration")
                        .str(2, "Duration of HTTP server requests")
                        .str(3, "s");
                    match n % 3 {
                        0 => metric.msg(5, data),
                        1 => metric.msg(7, data.int(2, 2).int(3, 1)),
                        _ => metric.msg(9, data.int(2, 2)),
                    }
                })
                .collect();
            export(r, metrics)
        })
        .collect()
}

fn odd_scope(r: &mut Rng) -> Msg {
    let mut out = Msg::default();
    if r.below(4) > 0 {
        let scope = Msg::default().str(1, r.pick(ODD)).str(2, r.pick(ODD));
        out = out.msg(1, scope.msg(3, odd_kv(r, 2)).msg(3, odd_kv(r, 2)));
    }
    for _ in 0..r.below(4) {
        let start = NOW + r.next() % 1_000_000_000;
        let mut span = Msg::default()
            .bytes(1, &id(r, 16))
            .bytes(2, &id(r, 8))
            .str(3, r.pick(&["", "", "k=v"]))
            .str(5, r.pick(&["op", "é\"", "x y"]))
            .int(6, r.next() >> r.below(64))
            .fix64(7, start)
            .fix64(8, start + r.below(3_000_000) - 1_000_000);
        for _ in 0..r.below(6) {
            span = span.msg(9, odd_kv(r, 3));
        }
        for _ in 0..r.below(3) {
            let event = Msg::default().fix64(1, r.next()).str(2, r.pick(ODD));
            span = span.msg(11, event.msg(3, odd_kv(r, 2)).msg(3, odd_kv(r, 2)));
        }
        for _ in 0..r.below(2) {
            let link = Msg::default()
                .bytes(1, &id(r, 16))
                .bytes(2, &id(r, 8))
                .str(3, "a=b");
            span = span.msg(13, link.msg(4, odd_kv(r, 2)).fix32(6, 1));
        }
        span = span.int(10, r.next()).int(12, 3).int(14, 4);
        span = span.msg(15, Msg::default().str(2, r.pick(ODD)).int(3, r.below(3)));
        out = out.msg(2, span);
    }
    out
}

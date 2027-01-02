# Marketplace session approaches

## Purpose

This page is the practical map of ways to run marketplace searches against
protected targets (mainly eBay's Akamai front end), how exit identity is named so a
session can be re-dialed, and what we observed from each approach. It complements:

- `search-session-reference.md` (search session and anti-bot reference evidence):
  dated measurements, response forms, TLS/header fingerprints, and SHA-256 of
  local evidence files.
- `session-pool-design.md` (network session pool design): the pool implementation
  (steps 1–4 landed: `carl direct-search` and eBay worker stages use the pool).
- [Setup and everyday usage](setup-and-usage.md): configured Decodo routes and
  credentials.

All marketplace requests in these approaches must use a proxy/VPN route — never
the operator's home IP.

## Exit identity: how to name and re-dial a Decodo session

Pool terminology (`session-pool-design.md`): an **exit group** names a configured
pool, such as `decodo_mobile` or `decodo_datacenter`. An **exit** is one specific
egress chosen inside that group. Cookies stay attached to their exit when reused
across channels (`LeaseRequest.identity`).

| Pool | Config `network_path` / group | Upstream endpoint | Sticky username / selection | Exit identity to record |
| --- | --- | --- | --- | --- |
| Decodo mobile (`product = mobile_proxy`) | `["decodo", "personal", "carl"]` → `decodo_mobile` | `gate.decodo.com`, ports `11000–19000` | `user-<proxy_user>-country-us-session-<20-char alnum>-sessionduration-<min>` | Token + gateway port + duration (+ observed exit IP) |
| Decodo residential (`product = residential_proxy`) | `["decodo", "personal", "residential"]` | `gate.decodo.com`, ports `11000–19000` | Same `-session-<token>-sessionduration-<min>` form with the residential `proxy_username` | Token + gateway port + duration (+ observed exit IP) |
| Decodo datacenter (`product = datacenter_proxy`) | `["decodo", "personal", "datacenter"]` → `decodo_datacenter` | `dc.decodo.com`, ports `11000–19000` in config (`10000–63000` allowed) | `user-<proxy_user>-country-us` — **no `-session-` parameter**; exit IP is pinned by **gateway port** | Gateway port alone identifies the sticky exit (`dc-port-<port>`); no timer |

Operational rules from live testing:

- Reusing the same token **and the same gateway port** returns the same exit IP
  across separate processes and clients while the sticky session lives.
- Changing gateway ports with the same token can land on a different exit IP.
  Carl's `select_decodo_session_settings` pins one gateway port for a provider
  session for this reason; our test scripts also pass `port_choice` explicitly.
- **Pinning port 11000 vs spreading ports matters for sampling methodology:**
  last night's random-port batches sampled across `11000–19000` and saw ~33% clean
  search draws in one sample, while tonight's 0/80 `wreq` pre-screen run had every
  token pinned to fixed port `11000`. Later two natural-Chrome runs on fixed port
  11000 also failed on first hit. When measuring pool yield, spread fresh tokens
  across random ports in `11000–19000` rather than pinning all of them to `11000`.
  (Whether gateway port itself biases peer allocation beyond random chance was
  not statistically established; fixed-port draws under-sampled the gateway pool.)
- Local cookie/session JSON files for manual testing store `decodo_exit_name`
  (token for mobile/residential, `dc-port-<port>` for datacenter) plus a `decodo`
  metadata object and cookies under `"cookies"`, which Carl's
  `load_cookie_snapshot()` accepts directly.

## Approach 1: Carl `wreq` direct requests (anonymous or cookie-seeded)

- What it is: Carl's `wreq` client with `Profile.Chrome154` emulation
  (`src/carl/io/wreq.py`), `ebay_search_plan(...)` from `src/carl/core/ebay.py`,
  over `ManagedDecodoWreqAcquirer` or a pool lease (`carl direct-search`). No
  browser process and no JS execution.
- TLS/H2: `wreq` `Chrome154` on Linux matched real Chrome 159's JA4
  (`t13d1517h2_8daaf6152771_cb7bf5808d99`), Peet hash, and HTTP/2 Akamai hash.
  Default header presets differ from Chrome 159 (`sec-ch-ua` grease/version
  order, `Accept` without `image/jxl`). Carl's eBay plan also sends
  `Referer: https://www.ebay.com/` and `Sec-Fetch-Site: same-origin` on search.
- What worked:
  - On clean exit peers, **anonymous** `wreq` (no cookies at all) got HTTP 200 with
    60 listings from initial SSR HTML (eBay search results are server-rendered,
    not loaded by later JS XHRs). One early session returned 11/11 consecutive
    queries at 5-second gaps after passing its first search.
  - Amazon (50/50) and Reverb (50/50 via `api.reverb.com/api/listings` with
    `Accept-Version: 3.0`) worked reliably on Decodo mobile; Facebook worked 49/50.
- Limits:
  - The early "pass once, pass 11/11 in a row" pattern did **not** hold across
    later batches. On fresh random mobile ports, single anonymous Carl query
    pass rates varied widely between runs (~33% pre-checks in one bracket batch
    vs 11% (8/72) in a later 72-token factorial ~11 hours later). The same
    sticky IP flips 200↔403 over ~60s without browser traffic (see findings
    update below).
  - On bad peers `wreq` gets static HTTP 403 `error_page` (~1.89 kB). Cookies from
    a failed homepage load usually do not fix it; exact Chrome 159 header
    overrides did not unlock search 403s by themselves. (`_trksid` URL suffix
    variants also made no difference: `plain` 3/24, `m570` 2/24, `p4624852` 3/24.)
  - Single-shot `wreq` pre-screening rejects sessions that fail their *first*
    request (see approach 4 — some sessions pass on retry via JS challenge).

## Approach 2: Browser cookie capture and handoff to Carl on the same exit

- What it is: `scratch/browser-cookie-metadata/reader.py` generates a disposable
  profile and unpacked extension; the extension exports cookies (with `value`)
  over native messaging — no CDP. Carl seeds those cookies into `wreq` or httpx on
  the **same Decodo sticky token, gateway port, and duration** that the browser
  used (Chrome connected to a loopback auth relay that injected Decodo credentials).
- What worked and what did not:
  - Homepage-only cookies (`bm_s`, `bm_so`, `bm_lso`, 3 cookies) seeded into Carl's
    homepage GET could turn home 403 into 200 on that peer, but subsequent Carl
    searches still got 403 (10/10 in one run).
  - Cookies from a browser that had **actually passed the search gate and reached
    `<Query> for sale` pages** (jar of 52 cookies) transferred to Carl `wreq` on
    the same sticky token/port and returned **5/5 HTTP 200 with 60 listings**.
- Requirements (revised by later experiments):
  - Browser and Carl must share exact sticky token + gateway port + duration only
    if you want to stay on the same exit. Later cross-exit tests disproved the
    stronger rule that a jar only works on its minting exit: well-formed jars
    minted by Chrome passed Carl searches on **other** mobile exit IPs where
    anonymous Carl got 403. See the findings update below.
  - Reaching `<Query> for sale` in Chrome helps (most cross-exit-good jars came
    from Chrome-search-pass sessions), but is not strictly required: a few
    homepage-only Chrome jars also produced portable Carl-good cookies, and
    many Chrome-search-pass jars failed Carl anyway.

## Approach 3: Scripted browser visits (Xvfb + xdotool, extension-loaded)

- What it is: disposable Chrome on a private Xvfb display, extension loaded via
  `xdotool` clicks on `chrome://extensions` Load unpacked, visits driven by
  `xdotool` URL bar input. Debug and extension details are in
  `search-session-reference.md`.
- Known deviations from natural desktop Chrome:
  - Xvfb has no hardware GPU → software WebGL renderer and fixed `1600x1000`
    virtual screen geometry.
  - Fresh disposable profile every run, no browsing history, no page-level mouse
    or keyboard interaction on eBay pages (URLs entered in address bar, so
    `Sec-Fetch-Site: none` typed navigation and zero search-box keystrokes).
  - Regular Chrome on Linux needs `--password-store=basic` under private
    `dbus-run-session` so cookie reads don't hang on KWallet.
  - `xdotool` Load unpacked dialogs are timing-sensitive under parallel load;
    serialize dialog setup if using it. Chrome for Testing was used experimentally
    earlier and then **excluded by project decision** — use only branded Chrome.
- Live challenge-retry comparison: 8 fresh Decodo mobile sticky exits on 8 random
  gateway ports (`11500–17680`) run in scripted Xvfb Chrome 159 (extension loaded,
  full images, retrying each search 6 times on the same sticky session, ~10s cycles)
  went **0/8**: all got static `Error Page` on homepage and all 48 searches, with no
  `Pardon Our Interruption` JS challenge ever offered. Carl `wreq` with those
  exported cookies on the same sticky token/port/duration got 8/8 HTTP 403
  `error_page`. By contrast, human-driven natural Chrome (no extension, real
  Wayland desktop, transparent namespace routing, random port `14266`) hit
  `Error Page` once, then got the JS challenge on retry and passed. Scripted Xvfb
  URL typing therefore did not reproduce the human path to the JS challenge.

## Approach 4: Human-driven natural Chrome over transparent OS-level routing

- What it is: regular branded Chrome 159 on the real desktop (Wayland native GPU,
  `navigator.webdriver` false), **no extension, no proxy flag, no CDP**, driven by
  the human with mouse and keyboard. Routing is invisible to Chrome's network
  configuration — done in an isolated Linux network namespace.
- Script: `scratch/browser-cookie-metadata/transparent_decodo_chrome.py` (run via
  `pkexec` so one KDE polkit GUI password prompt grants root for network setup;
  Chrome itself runs unprivileged as the user).
- How transparent routing works:
  1. Only the **network namespace** is isolated (`ip netns`). Filesystem, `/run/user`
     sockets, D-Bus, and GPU devices are unchanged. Chrome sees only loopback and a
     private veth interface — the host Wi-Fi interface does not exist in its namespace.
  2. Namespace `resolv.conf` (via `/etc/netns/<ns>/resolv.conf`, which `ip netns exec`
     bind-mounts) points to `127.0.0.1`, where a fake-IP DNS server answers A queries
     with `198.18.x.x` addresses and remembers `fake_ip -> hostname`.
  3. `ip route add local 198.18.0.0/15 dev lo table local` marks all fake IPs as
     local loopback addresses — **pure routing, no NAT and no conntrack dependency**
     (netfilter conntrack entries were not created for NAT REDIRECT in our test
     namespaces, so NAT `REDIRECT`/`DNAT` silently failed; local routes avoided NAT).
  4. A root TCP relay inside the namespace listens on `0.0.0.0:80` and `0.0.0.0:443`,
     reads the original fake IP via `getsockname()`, maps it back to the hostname,
     and opens HTTP CONNECT through the configured upstream HTTP proxy sticky session.
  5. `iptables-legacy` filter OUTPUT inside the namespace allows `-o lo` and drops
     all other packets for non-root UIDs. Root relay's own TCP to the proxy gateway
     exits via veth and host NAT `MASQUERADE`. WebRTC STUN and QUIC UDP from Chrome
     cannot leave the namespace — fail-closed against home IP leaks.
  6. Pre-flight checks before Chrome opens: root CONNECT test through upstream
     records `exit_ip`, and a **non-root** HTTPS request through fake-IP + local
     route must return the **same** `exit_ip`.
- Operational gotchas verified on this host:
  - X11 XWayland `:1` uses an abstract socket in the **host** network namespace and
    a private `/tmp` mount — unreachable from a new network namespace. Native Wayland
    (`/run/user/<uid>/wayland-0`) and session D-Bus are **filesystem** sockets and do
    work inside the network namespace. Launch Chrome with `--ozone-platform=wayland`
    and `WAYLAND_DISPLAY=wayland-0`, without `DISPLAY`.
  - Do not treat an early exit code of the launcher process as browser exit: track
    the Chrome main process (`--user-data-dir=<profile>` in `/proc/<pid>/cmdline`
    without `--type=`) among `ip netns pids <ns>` until it disappears (5s grace).
- What happened in live tests:
  - On two sampled mobile exits, natural Chrome hit the static `Error Page` and
    failed. On a third fresh mobile exit on random port `14266`
    (`LZZFTIH8qHzozFMZP8wN`, exit IP `96.225.154.90`), **human-driven Chrome failed
    on the first load (`Error Page`), retried, got Akamai's "Checking your browser"
    JS interstitial (`Pardon Our Interruption...`), passed it, and loaded real eBay
    search results.** The local relay log for that window recorded 128 `OPEN`
    tunnels with 0 relay errors (and 2 failed upstream CONNECTs), including
    `i.ebayimg.com` (listing image CDN, 6 tunnels), `ir.ebaystatic.com`,
    `sofe.ebay.com` (search backend), `rover.ebay.com`, and `sherlock` search
    autocomplete telemetry, plus one `api.ipify.org` tunnel. Session metadata is
    at `/data/tmp/agents/transparent-chrome-2_o8rhwc/session-info.json` (retained
    locally in `/data/tmp/agents`, not committed).

## Approach 5: Network session pool with homepage screening (implemented)

- What it is: Carl's pool (`carl.core.session_pool`, `carl.io.session_pool`,
  `carl.io.decodo_pool`, `carl.io.session_store`) manages leases, channels, exits,
  and cookie identities. Channels keep one identity + one exit + one client for
  their whole lifetime; a lease can switch channels between sequences while
  sequences keep one channel. Shared SQLite state lets multiple Carl processes
  share exit/channel knowledge. See
  `session-pool-design.md`.
- Exit screening (`src/carl/io/session_screening.py`): `homepage_setup` visits the
  site's homepage on a new channel before sending caller traffic.
  - Key rule matching the human observation above: **eBay often refuses a
    session's first visit and accepts its second** (`_HOMEPAGE_VISITS = 2`).
    Refused visits are retried on the *same session* before replacing the exit;
    an exit still refused after screening is culled before caller traffic is spent.
  - Screening budget is `EXIT_SCREENING` (`channels=60, seconds=120`) — a separate
    allowance from caller work because finding a good exit spends its own attempts.
  - A run of connection failures (3 consecutive transport failures) is treated
    as provider/network outage rather than bad site reputation, stopping token burn.
- Important boundary: screening tests homepage acceptance. A peer that passes
  homepage can still refuse cold search, and a peer that serves a JS challenge on
  retry may need browser execution to clear it (pool `wreq` cannot run JS challenges).

## Approach 6: Promptless netns Chrome + pre-seeded extension + kernel uinput

Current automated browser lane for controlled experiments (no CDP, no Xvfb, no
XWayland, no Chrome proxy flags, no JS synthetic input events, no home-IP traffic).

- What it is: regular branded Chrome 159 (`/usr/bin/google-chrome`) on native
  Wayland on the real desktop, launched inside the transparent fake-IP network
  namespace from Approach 4. Routing to Decodo mobile is external to Chrome
  (root TCP relay inside the netns does HTTP CONNECT with Decodo credentials), so
  Chrome itself has no proxy setting and cannot see the proxy.
- Root automation entry point: fixed root-owned script
  `/usr/local/lib/carl-ebay/supervisor.py` invoked via `pkexec`. A polkit rule
  (`/etc/polkit-1/rules.d/49-carl-ebay-ns.rules`) grants **only** user
  `altendky` passwordless execution of **only** that exact script with strict
  validated args (`--exit-type`, `--token` 20 alnum, `--gateway-port`
  11000–19000, `--duration` 10–120). The supervisor holds
  `/run/lock/carl-ns-supervisor.lock`, so netns sessions run **one at a time**
  (host veth names `ve-db-host`/`ve-db-ns` are shared).
- Extension loading without CDP or UI clicks: extension files and Preferences
  `extensions.settings` block are pre-seeded into a disposable profile copy
  before Chrome starts. Extension background worker talks to Python over a
  loopback file/pipe bridge (`ext_driver.py`) for probes, cookie reads,
  `focus_window`, tab id lookup, and navigation — not page control via JS.
- Trusted input via Linux `uinput` (`uinput_driver.py`):
  - `/etc/udev/rules.d/85-carl-uinput.rules` sets `/dev/uinput` group `plugdev`
    mode `0660`; user `altendky` is in `plugdev` (no sudo per run).
  - Emits kernel `EV_KEY` / `EV_ABS` / `EV_REL` events so Chrome generates full
    trusted `keydown` → `keypress` → `beforeinput` → `input` → `keyup` and real
    pointer/click trajectories. Loopback verification recorded 238 events with
    0 `isTrusted=false` events.
  - Guardrails: never run uinput when the screen is locked (`loginctl
    show-session 3 -p LockedHint` must be `no`) — scripts check a lock guard
    before every uinput burst and halt cleanly into closing test Chrome. Never
    kill root `supervisor.py` processes directly: close test Chrome via
    `ext_driver.stop_chrome(profile_dir)` and let the supervisor remove netns,
    veth, and iptables state itself. Verify no `--user-data-dir` under
    `/data/tmp/agents/` remains; never `pkill` generic `chrome` (the user's own
    desktop Chrome uses the default profile).

### Bandwidth root cause and profile template fix (important)

Fresh disposable Chrome profiles were downloading Chrome component models on
almost every session — **this, not eBay pages, caused multi-GB evening burn**:

- Byte-counted relay capture over datacenter: eBay homepage HTML itself was
  ~0.2 MB plus ~0.16 MB static assets, while
  `optimizationguide-pa.googleapis.com` downloaded **~41.6 MB in 60s**
  (`model.tflite` 36.8 MB, plus 4.6 MB / 3.5 MB models), plus Wasm TTS engine
  `bindings_main.wasm` (~24.4 MB), CRX component caches (~25/8/7 MB), and
  on-device head-suggest models (~8 MB). Roughly ~60 MB one-time per fresh
  profile; dozens of sessions burned a 2 GB mobile top-up in an evening.
- Fix: pre-warmed clean template profile at
  `/data/tmp/agents/carl-profile-template/profile` (models/components already
  present, Cookies SQLite files and History/Last Session/Tabs removed so it is
  cookie-free). Each session copies the template into its isolated work dir and
  merges only the `extensions` Preferences block (never overwriting whole
  Preferences, which would drop model metadata).
- Result: verified over a datacenter byte counter, a 40s background session
  dropped from ~35–42 MB to **~0.85 MB** with no domain blocking.

## Approach 7: Experiment activity & jar journal (separate from Carl's DB)

- Package files (standalone, additive to Carl; stdlib `sqlite3`):
  - `src/carl/core/experiment_journal.py`: canonical cookie sorting/hashing
    (`jar_id` = UUID5 of SHA-256 of canonical cookie JSON — content-addressed
    immutable jar nodes), `ExitRecipe` (exit key = hash of group, network path,
    host, port, sticky username; separate from effective exit IP), client
    profiles, outcomes.
  - `src/carl/io/experiment_journal.py`: `ActivityJournalStore` (WAL SQLite,
    `foreign_keys=ON`, `secure_delete=ON`, `0600` file in `0700` dir, default
    `~/.local/state/carl/experiment-journal/journal.sqlite3`; additive schema via
    `user_version`). Optional `secrets_to_redact` masks proxy passwords.
  - `src/carl/experiment_journal_cli.py`:
    `uv run python -m carl.experiment_journal_cli observe "..." [--category ...]`,
    `summary`, `query "SELECT ..."` (SELECT-only, `PRAGMA query_only=ON`).
- Data model:
  - `exits` (recipe identity) and `client_profiles` (browser/wreq, proxy
    mechanism, display mode, automation mode, CDP flag, etc.).
  - `cookie_jars` (immutable full cookie JSON incl. values, stored locally only,
    plus `cookie_names_json` and `lineage_id`), `jar_lineages` (tracks origin
    exit/IP of a jar family), `jar_domains` (indexed domain lookup). The empty
    jar has fixed id `94ac0df7-7e52-5f63-beb4-8c09364de92a`.
  - `activities` form a graph: each action has ordered input jars
    (`activity_jar_inputs` for merges/multiple jars in) and optional output jar
    (`input_jars=[...]`, `output_jar=...`), `is_network` flag for non-network
    actions like merges/subset exports, `parent_id` for tiered grouping
    (batch → session → individual steps), `ordinal`, `exit_ip`, `query`, `url`,
    `classification`, `http_status`, `listing_count`, `worked` (1/0/NULL — use
    NULL for non-applicable or skipped actions so they are not miscounted as
    failures). A child action's `input_jars` normally chain from the previous
    action's `output_jar`, allowing exact jar-difference analysis per step.
  - `observations` (free-text timestamped facts such as Decodo credit outages,
    with optional `until_at` intervals, `category`, and loose `entity_type`/
    `entity_id` links via `observation_links`) are kept separate from
    `assessments` (optional human/agent hypotheses with `verdict` and
    `notes`). Raw observations are the primary goal; hypotheses are explicitly
    labeled and never overwrite recorded data.
- Trap avoided twice (keep enforcing): raw `chrome.cookies` dicts use `httpOnly`,
  while Carl's `seed_wreq_jar` expects `http_only` and throws local
  `KeyError: 'http_only'` **before any network request**. Always pass raw
  browser cookies through `load_cookie_snapshot()` or
  `normalize_cookies_for_wreq()` (maps both spellings plus `expirationDate`).
  For Carl `wreq` jars use `export_wreq_jar(jar, hosts)` + `seed_wreq_jar` from
  `src/carl/io/decodo_pool.py`, which round-trip cleanly.

## Approach 8: Patchright CDP on branded Chrome 159 (no uinput, no extension bridge)

Newer browser lane replacing uinput and native-messaging cookie export while keeping
natural browser fingerprints. Patchright (`channel="chrome"`) drives installed
`/usr/bin/google-chrome` over CDP with patches avoiding the `Runtime.enable` leak
and removing `--enable-automation`.

- Recommended launch (`launch_persistent_context`): `channel="chrome"`,
  `headless=False`, `no_viewport=True`, `user_data_dir=<disposable dir>` (no custom
  UA or extra headers — Patchright's own README recommends this exact config for
  "Chrome without Fingerprint Injection"). Patchright default switches also
  include `--disable-background-networking` and disable `OptimizationHints`,
  reducing model-download bandwidth burn.
- Input via `page.mouse.click(x, y)` and `page.keyboard.type(...)` / `Enter`:
  CDP `Input` domain produces `isTrusted=true` DOM events (verified on loopback:
  70 events, 0 untrusted, full pointer/key chains) **without** touching OS cursor,
  window focus, fullscreen, or screen lock. Avoid `locator.click()` actionability
  waits on eBay (10s timeout observed on search box); compute center from DOM
  rect and use `page.mouse.click`. Avoid JS `.fill()` / `dispatchEvent`
  (`isTrusted=false`).
- Cookie read/write via Python `context.cookies()` / `context.add_cookies()`
  (no extension or native messaging host needed). Convert Playwright `expires`
  (`-1` = session) into `expirationDate`/`session` before seeding Carl `wreq`.
- Isolated-world `page.evaluate` is Patchright's default and works for DOM
  probes without main-world injection; retry `evaluate` on navigation-context
  races (`Execution context was destroyed`) rather than aborting a session.
- Two proxy/routing modes tested side by side (10 pairs, interleaved concurrent
  sessions, fresh mobile tokens; 20/20 searches focused and submitted):
  - `pr_netns`: Patchright inside transparent netns
    (`pw_ns_supervisor.py` via passwordless pkexec polkit rule
    `50-carl-pw-ns.rules`, unique veth names, 4 slot locks in
    `/run/lock/carl-pw-ns-slot-*.lock`). Home OK 10/10, Chrome search 2/10,
    cross-exit 2-query-good jars (both of 2 target IPs) 2/10.
  - `pr_native`: built-in Playwright `proxy={server, username, password}` on
    host network (no netns). Home OK 10/10, Chrome search 1/10, cross-exit
    2-query-good jars (both targets) 2/10. Statistically equivalent eBay pass
    rates to netns — transparent netns routing does **not** penalize admission.
  - **WebRTC leak difference is decisive:** `pr_netns` had **0/10** sessions
    with any public WebRTC candidate IP; `pr_native` had a **non-proxy public
    `srflx` candidate IP** (home public IP) on **9/9 measured** sessions even
    with `--force-webrtc-ip-handling-policy=disable_non_proxied_udp`. Chromium
    also rejects authenticated SOCKS5 and blocks `--load-extension` on branded
    Chrome 159 by default. Netns remains necessary for hard fail-closed
    protection against WebRTC/DNS bypasses when not burning the home IP.
  - In this batch Chrome-search-pass final jars went **3/3 cross-exit 2-query**
    on other mobile IPs (6/6 cross jobs passed both queries), whereas own-exit
    Carl checks immediately after Chrome failed on 2 of those 3 good jars.
    Again: own-exit point checks are noisy; cross-exit checks on fresh IPs are
    more reliable, and Chrome search-200 final jars carry cross-exit quality.

## Findings update (late Dec 2026 – early Jan 2027 batches)

Key replicated observations from promptless netns + uinput batches recorded in
the journal (mobile exits unless noted):

1. **Exit admission fluctuates on its own, independent of Chrome traffic.**
   - Sticky IP stability: 20/20 tokens (10 `session`, 10 `session_iplock`) kept
     the exact same exit IP across 8 checks at 5s intervals (~40s). So 200↔403
     flips ~20–60s apart on one token are not explained by IP rotation at that
     sampling resolution.
   - Timed no-browser control (`no_chrome_wait`, n=6): anonymous Carl single
     query got pre 200 on 2/6 and post 200 on 2/6 across ~64s gaps, with **one
     200→403 and one 403→200** flip and **zero Chrome running** on those exits.
     Chrome arms showed similar small-sample transition counts.
   - Pool-level anonymous Carl single-query pass rate drifted across runs:
     6/18 (33%) pre-checks in one bracket batch vs 8/72 (11%) in a 72-token
     factorial later (~11 hours apart). Exit-pool composition or Akamai posture
     changes over hours; compare arms within the same interleaved batch.
2. **Homepage acceptance is weak and separate from search admission.**
   - Chrome home OK after bounded `F5` reloads is near-universal on healthy
     exits (initial home is often 403 `Error Page`, then 200 real home after one
     uinput `F5`; 10/12 home OK in the 12-Chrome-session bracket batch).
   - Pure Carl on residential (`residential_warmup_sample`, n=10): `home_1` 403
     10/10, `home_2` 200 real HTML 10/10 on the same session/cookie jar, then
     `search_1` 200 on only **1/10** and `search_2` 0/10 on that one (0/10
     two-query pass).
   - `_trksid` URL variants do not drive Carl search pass/fail (72 independent
     fresh tokens: `plain` 3/24, `m570` 2/24, `p4624852` 3/24). Earlier 5/5 vs
     0/4 Chrome URL `_trksid` correlation was small-sample coincidence.
3. **Good jars are cross-exit portable — once they are actually good jars.**
   - Cookie portability across different mobile exit IPs is real and replicated
     on several jars. In the 12-session bracket batch, cross-exit checks ran
     **two** Carl queries at 5s gaps on a different exit (`carl_worked` required
     both). 5 jars whose own-exit Carl-with-Chrome-cookies 2-query check passed
     went **5/5 cross-exit**; all 7 jars that failed that own-exit Carl check
     went **0/7 cross-exit**. So an immediate own-exit Carl 2-query test cleanly
     predicted cross-exit portability in that sample (5/5 vs 0/7).
   - Reaching Chrome search 200 (`<Query> for sale`, ~60 items) is neither
     sufficient nor strictly necessary for a Carl-good jar: 1 of 5
     Chrome-search-pass jars failed Carl both on its own exit and cross-exit,
     while 1 of 7 Chrome-search-fail Chrome jars passed Carl 2-query checks both
     ways (that 36-cookie jar had neither `bm_sv` nor `ak_bmsc`).
   - Ablation earlier on one portable jar (`78Hecj...` lineage) showed
     first-party `.ebay.com`/`www.ebay.com` cookies suffice without third-party
     ad cookies and without `ak_bmsc` — base cookie set matters.
4. **Chrome-minted vs Carl-minted jars differ in multi-query durability.**
   - Pure Carl single-shot anonymous passes (8 distinct 200 jars) tested on two
     different-IP mobile exits each were **bimodal for query 1**: 4 jars passed
     both targets, 4 failed both targets, 0 split 1/2 (so 2-target cross-exit
     tests cleanly separate genuine q1-portable jars from fluke 200s; roughly
     4/72 ≈ 5.5% of random fresh tokens yielded a q1-portable jar).
   - But those Carl-minted jars mostly failed **query 2 five seconds later** on
     cross-exit targets: q2 passed only **1/7** (6 clean HTTP 403s; 1 target
     skipped q2 after q1 transport failure). Only 1/8 Carl-minted jars proved a
     2-query cross-exit pass, vs **5/5** for the Chrome-minted Carl-good jars.
5. **Cookie-set comparison points at Akamai sensor-JS cookies (hypothesis, not
   proven cause).**
   - Pure-Carl 200 jars averaged **14 cookies, 1 domain**, with **0/8 `bm_sv`**,
     **0/8 `ak_bmsc`**, 0/8 `bm_lso`, but 8/8 `ds2`, 8/8 `ns1`, `bm_s`, `bm_so`,
     `s`, `dp1`, `nonsession`.
   - Chrome-search-pass jars averaged ~60–69 cookies across ~16 domains
     (page JS/ad pixels set third-party cookies Carl never requests) and had
     **5/5 `bm_sv`**, **5/5 `ak_bmsc`**, **5/5 `ns1`** (`ns1` also appears in
     Carl's 200 search jars and 0/6 Chrome-search-fail final jars — a marker of
     a real search-200 response). `_abck` was in **0** jars across winners and
     losers (earlier 48-lineage check).
   - Step snapshots: `bm_sv` was 0/12 after `home_initial` and 0/9 after
     `home_uinput_f5_1`, then rose during `browse_first` internal link click /
     scroll / back navigation (`browse_back_home` 5/5) and during
     `uinput_search_1`. Chrome `direct` searches mostly reached `/sch/i.html`
     and got 403; `browse_first` searches also failed when submitted from
     `/b/` pages without search-box rect — `Alt+Left` back to home restored a
     working search box.
   - Hypothesis (recorded as a separate journal `assessments` row, not a fact):
     running Akamai's JS sensor in real pages lets Chrome mint/update `bm_sv` /
     `ak_bmsc` that HTTP-only Carl never gets, contributing to multi-query
     durability — with counterexamples (a 36-cookie jar lacking both still
     passed 2-query Carl once), so cookie freshness and exit admission state
     also matter.

## Headless Wayland compositor and full outbound traffic logging

### Headless GNOME Shell compositor (no desktop windows)

- `gnome-shell --headless --wayland --no-x11 --wayland-display=<unique-sock> --virtual-monitor 2021x1137`
  runs a virtual monitor with **no window on the user's desktop**. Each netns
  session launches its own compositor outside netns (as `altendky` via `runuser`)
  with a **private `dbus-daemon --session`** (`DBUS_SESSION_BUS_ADDRESS` pointed
  at it), `GSETTINGS_BACKEND=memory`, and isolated `XDG_CONFIG_HOME`,
  `XDG_DATA_HOME`, `XDG_STATE_HOME`, `XDG_CACHE_HOME` under the session workdir.
  Chrome inside netns receives `WAYLAND_DISPLAY=<that socket>` and that private
  D-Bus address. Wayland pathname sockets live on the shared filesystem, so they
  work across network namespaces; GPU `/dev/dri` nodes are also shared.
- Offline verification (against `about:blank`, `--host-resolver-rules` blocking
  DNS) on branded Chrome 159 via Patchright (`channel="chrome"`,
  `headless=False`, `no_viewport=True`): `navigator.webdriver == false`,
  `ANGLE (Intel, Mesa Intel(R) UHD Graphics 630 (CFL GT2), OpenGL ES 3.2)` (real
  Intel GPU, not llvmpipe/SwiftShader), `screen = 2021x1137`, `innerH < outerH`
  (`962 < 1105`), `dpr = 1`, `visibilityState = visible`, `document.hasFocus() == true`.
- Alternatives rejected:
  - `kwin_wayland --virtual`: `eglInitialize failed` for KWin's own scene,
    reported `3840x2160` instead of requested virtual size, and tried to talk to
    host `org.kde.kglobalaccel` / portals.
  - Running `gnome-shell` on the **shared session D-Bus** (do not do this):
    it spawns `ibus-daemon`, activates calendar/geoclue services, writes
    `~/.local/share/gnome-shell` and `xsettingsd.conf`, and **exports its
    `WAYLAND_DISPLAY` into `systemd --user` and D-Bus activation environments**.
    With a custom socket name, that env pollution makes subsequently restarted
    services (e.g. `plasmashell`) try to open the nonexistent socket.

### `network_logs` table in the experiment journal (schema v2/v3)

`ActivityJournalStore` migrates schema `user_version` 1 → 2 (`network_logs`) → 3
(`activities.network_log_profile`). `network_logs` holds outbound network observations with:

- `session_activity_id` (FK → `activities.id`, required) and `activity_id` (FK →
  `activities.id`, resolved to the innermost child step activity whose
  `[started_at_utc, ended_at_utc]` window — plus 0.25s edge tolerance — contains
  the event timestamp, falling back to the session activity).
- `epoch` / `ts_utc`, `source` (`dns`, `relay`, `nflog`, `chrome`), `event`,
  `outcome`, `transport`, `direction` (`egress` vs `loopback`), `src_ip`,
  `src_port`, `dst_ip`, `dst_port`, `hostname` (from DNS query or fake-IP
  reverse map), `dns_qtype` / `dns_qtype_name` / `dns_ancount`,
  `upstream_status` (Decodo HTTP CONNECT status), `uid`, `packet_count`,
  `bytes_sent` / `bytes_recv`, `duration_ms`, `detail`, `data_json`. Text fields
  pass through the journal's secret redactor.

Capture layers inside the netns (all fail-closed routing rules unchanged — root
relay is exempt via UID, non-root non-loopback traffic still hits `DROP`):

1. **DNS (UDP 53 on loopback):** inner DNS server logs every query including
   non-`A` types (`AAAA`, `HTTPS`, etc.), returning fake `198.18.x.x` for `A` and
   empty `NOERROR` (`outcome = answered_empty`) otherwise. No DNS leaks to host.
2. **Inner TCP relay (ports 80/443):** emits structured JSONL events with a
   `conn_id` correlating `connect_open`, `connect_close` (bytes sent/received,
   lifetime), `connect_fail` (Decodo `upstream_status` such as 403/407/522), and
   `connect_error`. Ingest merges open+close into one `event = tunnel` row.
3. **NFLOG via pure-stdlib netlink listener** (`pw_nflog_listener.py`, runs inside
   netns as root): Python `AF_NETLINK` `NETLINK_NETFILTER` socket bound via
   `NFULNL_CFG_CMD_BIND` (unicast to that socket, no multicast group guessing).
   `iptables-legacy` `OUTPUT` NFLOG rules before `-o lo ACCEPT` and policy `DROP`:
   - `syn_lo`: all non-root loopback TCP initial SYNs — distinguishes relay
     attempts (`loopback_relay_syn`) from loopback non-80/443 TCP attempts that
     get kernel RST (`refused_loopback_port`) and normal local CDP loopback
     (`loopback_local`).
   - `udp_lo`: non-root loopback UDP to ports other than 53 (fake-IP QUIC/UDP hits
     loopback ICMP port unreachable rather than iptables DROP, so logging only
     the DROP rule would miss it) — classified `quic_udp_unsupported`,
     `webrtc_stun_turn_unsupported`, or `udp_loopback_unsupported`.
   - `icmp_lo`: loopback ICMP from non-root.
   - `drop_ns`: all non-root non-loopback packets before policy DROP — 100% policy
     drops (`dropped_policy`, `direction = egress`), recording real-IP STUN/UDP
     or direct-IP traffic that bypassed fake DNS.
   - Stores parsed packet headers only (never packet payload bytes). Reports
     `NFULA_SEQ` gaps and `ENOBUFS` in periodic/final `nflog_stats` lines; outer
     ingest logs a `data_quality` observation linked to the session if either
     exceeds zero. Startup self-test verifies NFLOG `syn_lo` events, DNS events,
     and relay `connect_open` events were all captured before Chrome starts.
4. **Coalescing at ingest:** packet-level NFLOG rows with identical
   `(event, outcome, transport, dst_ip, dst_port, src_port, flags)` within a 3s
   window merge into one row with exact `packet_count` and summed IP
   `bytes_sent` (`data_json.window_start/window_end` records span). DNS, tunnels,
   relay failures, and Chrome `requestfailed` rows are never coalesced.

**Distinguishing "not recorded" from "recorded zero" (`network_log_profile`):**
`activities.network_log_profile` (added in schema v3, nullable) is `NULL` for
activities with no outbound network recorder attached (all pre-change activities,
non-netns Carl activities, and netns sessions that failed setup before NFLOG
self-test) and `'netns_full_v1'` for sessions where the netns NFLOG+DNS+relay
recorder was started and passed the pre-Chrome startup self-test — **even if 0
rows ended up in `network_logs`**. Always set on session rows by the headless
runner (and only after verifying `nflog_stats.packets` is present in session
`data_json`); `record_network_logs` also fills it via `COALESCE` if unset. Do not
infer recording from timestamps alone or from `COUNT(network_logs) = 0`:
post-migration sessions can fail before the recorder starts (`NULL` + 0 rows).
`observations` with `category = 'schema_change'` marks when schema v2 went live
(`2027-01-01T15:27:41Z`), and session `data_json.netlog_summary.nflog_stats`
reports raw NFLOG `packets`, `seq_gaps`, and `enobufs` for each recorded session.

Example SQL queries (via `uv run python -m carl.experiment_journal_cli query "..."`):

```sql
-- Separate uninstrumented sessions from instrumented ones and show log counts
SELECT a.id, a.action_type, a.network_log_profile, COUNT(n.id) AS log_rows
FROM activities a
LEFT JOIN network_logs n ON n.session_activity_id = a.id
WHERE a.kind = 'session'
GROUP BY a.id;

-- Dropped/unsupported outbound breakdown for a session
SELECT outcome, transport, hostname, dst_port, SUM(packet_count) AS packets,
       SUM(bytes_sent) AS bytes_total
FROM network_logs
WHERE session_activity_id = '<session-uuid>'
  AND outcome IN ('dropped_policy', 'quic_udp_unsupported',
                  'webrtc_stun_turn_unsupported', 'udp_loopback_unsupported',
                  'refused_loopback_port', 'connect_failed')
GROUP BY outcome, transport, hostname, dst_port
ORDER BY packets DESC;

-- Upstream proxy CONNECT failures by target host and status
SELECT hostname, upstream_status, COUNT(*) AS n
FROM network_logs
WHERE event = 'connect_fail'
GROUP BY hostname, upstream_status
ORDER BY n DESC;
```

Batch runner: `scratch/browser-cookie-metadata/pw_headless_netlog_runs.py`
(`--total`, `--parallel`, `--delayed-min` — delayed phase skipped automatically
when 0 immediate winners; uses real session/step wall-clock timestamps for
activities so `activity_id` linkage reflects when traffic actually happened).
Read-only summarizer: `scratch/browser-cookie-metadata/summarize_netlog_batch.py`
(`--latest` or `--batch-id`).

### Observed validation of capture lane (2027-01-01 ~15:35–15:43 UTC)

- **Infrastructure:** 10 headless-GNOME netns Chrome sessions across a 2-session
  smoke and an 8-session 4-parallel batch all ran on branded Chrome 159 with exact
  Intel UHD 630 ANGLE WebGL renderer, `dpr=1`, `webdriver=false`, and **0 public
  WebRTC candidate IPs**. Every session reported **0 NFLOG `seq_gaps` and 0
  `ENOBUFS`**. Post-run checks found 0 leftover netns, veth links, Chrome
  processes, compositor processes, or NFLOG listeners; `systemd --user` env kept
  `WAYLAND_DISPLAY=wayland-0`.
- **Search admission varied sharply within minutes (time-window effect seen
  before):** two sequential smoke sessions at 15:35–15:37 UTC both got Chrome
  `search_1` and `search_2` HTTP 200 (~62 listings; one recovered from `403` home
  on reload), and those 2 jars passed **4/4 cross-exit 3-query Carl jobs (12/12
  HTTP 200)** on 2 fresh mobile IPs each. Four minutes later, 8 parallel Chrome
  sessions all got `home_initial` 403 → reload `200` home (8/8), then Chrome
  `search_1` 403 **0/8**, Carl own-exit 0/8, and cross-exit 3-query 0/16 (all 403).
  Both smoke jars had `ns1` and 67/92 cookies; all 8 fail jars lacked `ns1` and had
  50 cookies. `bm_sv` was present in all 8 fail jars too (so `bm_sv` presence
  alone was not selective here).
- **Unsupported/blocked traffic observations (not causal claims):**
  - `dropped_policy` (non-loopback iptables DROP before exit) contained **zero TCP
    SYNs**: all Chrome TCP connection attempts went to fake `198.18.x.x` IPs via
    the inner relay. The only `uid=1000` non-loopback policy drops were Chrome
    mDNS multicast UDP to `224.0.0.251:5353`. Remaining TCP `ACK`/`RST` policy
    drops were socketless (`uid NULL`) tail packets to Decodo gateway ports on
    closed inner-relay sockets.
  - **QUIC UDP 443** attempts failed on loopback (~25–41 packets/session) before
    Chrome fell back to TCP 443 tunnels.
  - **ThreatMetrix (`aa.online-metrix.net`)** appeared (DNS, 3 TCP 443 tunnels,
    and 3478 probes) **only in the 2 Chrome-search-pass sessions and in 0/8
    Chrome-search-fail sessions**. In both winners it also attempted
    WebRTC/TURN over **UDP 3478** (14 and 22 packets) and **TCP 3478** (4 SYNs) —
    all failed in our netns (loopback ICMP unreachable / TCP RST on unhandled
    fake-IP port 3478). Yet both winners still passed Chrome search and cross-exit
    Carl 12/12, so **ThreatMetrix TURN connectivity on 3478 is not required** for
    either here.
  - Decodo `CONNECT` upstream failures in the 8-session batch: **115 `522`**
    (target connect timeouts at exit, mostly Google/doubleclick/pinterest
    beacons plus some `svcs.ebay.com` in the noisier sessions) and **34 `403`**
    (notably `live.us.shoplive.cloud` — consistent with Decodo blocking video/
    livestream hosts). PerimeterX `perfdrive.com` had 0 `connect_fail` in this
    batch.

## Reference NAT route runs (no fake-IP, no DROP) — 2027-01-01

To separate what eBay/ThreatMetrix JS *attempts* from what our transparent
netns allows through, three reference sessions ran on private headless
`gnome-shell` Wayland (private D-Bus, isolated `XDG_*`) inside a normal NAT
netns with **no fake-IP routing and no DROP rules** and with full logging:

- Netns NFLOG packet capture (outbound TCP SYN/RST, all non-loopback and
  non-DNS UDP, inbound TCP RST and ICMP) via `pw_nflog_listener.py`.
- Logging UDP DNS forwarder (`pw_ref_dns.py`) on `127.0.0.1:53` forwarding to
  the LAN resolver and recording qnames, qtypes, rcode, and A/AAAA answers.
- Chrome NetLog (`--log-net-log=...`, default capture mode) parsed into
  `network_logs` `http_response` (with method, URL without query, final status,
  protocol `h3_quic` vs `tcp`, Decodo CONNECT tunnel status) and
  `chrome_net_error` rows.

Recording scripts and helpers (source copies in `scratch/browser-cookie-metadata/`):
`pw_ref_supervisor.py` (root netns supervisor, polkit passwordless path),
`pw_ref_dns.py`, `pw_ref_netlog.py`, `pw_ref_runs.py`, and `pw_runner.py`
(`webrtc_policy`, `netlog_capture` params). Recorded in journal with
`action_type='pw_ref_route_session'` and `network_log_profile='ref_nat_full_v1'`
(3 sessions, 3,804 `network_logs` rows, 0 NFLOG sequence gaps; batch
observation `category='reference_route'`). Two direct sessions touched eBay
from the home public IP for reference measurement with explicit user
authorization; do not repeat direct runs without explicit authorization.

Arms and outcomes:

| Arm | Route / proxy | WebRTC flag | Home | Search |
| --- | --- | --- | --- | --- |
| `direct_webrtc_default` | Home NAT direct (no proxy) | default (flag omitted) | 200 first hit (no 403) | both 200 usable |
| `direct_webrtc_nopudp` | Home NAT direct (no proxy) | `disable_non_proxied_udp` | 200 first hit (no 403) | both 200 usable |
| `decodo_native_proxy` | Chrome native HTTP proxy to Decodo mobile | `disable_non_proxied_udp` | 403 then reload 200 | `search_1` 403 error |

Key observations (reference vs 10 `netns_full_v1` transparent Decodo runs):

- **ThreatMetrix TURN/STUN `3478` actually gets replies on a normal route.**
  On direct runs, `aa.online-metrix.net:3478` saw 8 UDP packets egress and
  Chrome NetLog shows UDP socket responses received (`220` bytes) plus TCP 3478
  connections established and receiving data (`148` bytes per socket). In the
  transparent netns runs, 100% of UDP 3478 died at fake-IP loopback and TCP
  3478 got instant loopback RST — packets never left toward ThreatMetrix.
  ThreatMetrix operates that TURN server, so it can compare client-reported
  attempts against packets actually received at its server. However, both
  transparent-netns winners still passed Chrome search and 12/12 cross-exit
  Carl checks despite failing TURN 3478 — it is not an immediate hard gate.
  `aa.online-metrix.net` probes only ran at all when search pages rendered real
  results (`usable_results`), never on `403 error_page` sessions.
- **Live-shopping video failure is a Decodo gateway restriction, not an eBay
  block of the exit.** On direct, `live.us.shoplive.cloud` returned ~93–95
  HTTP 200 HLS responses per session. Through Decodo (both transparent netns
  and native HTTP proxy), Chrome CONNECT failed — NetLog socket tunnel headers
  show `HTTP/1.1 403 Forbidden` with `x-error-message: Access denied. You're
  trying to access a restricted target...` from Decodo itself. So eBay's live
  shopping player fails to load in 100% of Decodo sessions (and succeeded on
  direct), a consistent behavioral difference JS on the page can observe.
- **Chrome native HTTP proxy leaks home public IP via WebRTC `srflx` even with
  `disable_non_proxied_udp`.** In `decodo_native_proxy`, HTTP traffic exited
  via Decodo (`exit_ip_mismatch=False`), but Chrome sent a STUN UDP packet
  directly outside the proxy to `stun.l.google.com:19302` and produced a
  `srflx` candidate containing the home public IP (`exit_ip_in_candidates=False`,
  non-exit public candidate present). With a configured native HTTP proxy,
  `disable_non_proxied_udp` does not block all non-proxied UDP. The fail-closed
  transparent netns prevented this (0 public WebRTC IPs in all 10 netns runs).
  Also with no proxy configured, `disable_non_proxied_udp` still allowed STUN
  UDP and `srflx` candidates (Chrome only applies non-proxied UDP restriction
  relative to proxy routing).
- **HTTP/3 QUIC is heavily used on direct CDN traffic, absent on all Decodo
  runs.** Direct runs sent ~1,764–1,801 UDP 443 packets and served ~98
  `i.ebayimg.com` and ~90 `ir.ebaystatic.com` responses over `h3_quic`.
  `www.ebay.com` documents and Akamai sensor POSTs used TCP in both. Native
  HTTP proxy disabled QUIC entirely (`udp_quic_443_pkts=0`); transparent netns
  dropped QUIC on loopback.
- **Our fast scripted navigation cadence aborts sensor/beacon traffic on
  slower proxy exits.** On direct runs, all Akamai sensor `/jhUKic` POSTs
  completed with HTTP `200` or `202` (10–11 per run, **0** aborted; `202` is
  normal Akamai acceptance) and all ThreatMetrix `h.`/`h64.`/random-token
  image beacons completed HTTP `200` (**0** aborted). In the 10 netns runs,
  `/jhUKic` XHR `ERR_ABORTED` occurred in **5/10 sessions** and 2 ThreatMetrix
  beacons were `ERR_ABORTED` right as the next search navigation began.
  Slower proxy `CONNECT` setup (~0.25–0.6s) plus fixed ~4.5s post-load sleeps
  cuts off in-flight sensor POSTs before the next page load.

## Protocol, port, and target-restriction findings (Decodo docs + live probes, 2027-01-01)

Sources (official Decodo docs):

- Mobile protocols and ports: <https://help.decodo.com/docs/mobile-proxy-protocols>
- Mobile advanced parameters: <https://help.decodo.com/docs/mobile-proxy-advanced-parameters>
- Mobile restricted targets: <https://help.decodo.com/docs/mobile-proxy-restricted-targets>
- Target group ID verification (residential only): <https://help.decodo.com/docs/accessing-target-groups-after-id-verification>
- Residential protocols (SOCKS5 UDP/HTTP3 + MASQUE): <https://help.decodo.com/docs/residential-proxy-protocols>
- Error code / `x-error-message` definitions: <https://help.decodo.com/docs/residential-proxy-error-definitions>

Key facts and live non-marketplace probe results:

- Mobile and residential default accessible ports are **TCP 80 and 443 only**.
  Other ports require a `compliance@decodo.com` unblock request (specify port,
  specific use case, target, and explicitly **UDP** vs **TCP** for MASQUE/UDP;
  company details or ID verification may be required). Dedicated ISP and
  Datacenter Pay/IP only allow `80, 443, 563, 8443, 43` and **cannot** unblock more.
- `403` `x-error-message: Access denied. You're trying to access a restricted target...`
  is **Decodo's gateway restricted-target response**, not an eBay/Akamai response.
  Mobile has extra restrictions beyond the standard blacklist. Categories marked
  `*` (`Streaming`, `Business`, `Mailing`) can be unblocked after ID verification
  **only on rotating Residential subscriptions**, not on mobile. Target unblock
  requests go through Decodo **live chat** (URL, specific use case, approx GB,
  company info; compliance reviews by email; active paid plan required, no trials).
- Live probes confirmed:
  - `live.us.shoplive.cloud:443` CONNECT returns **200 OK on Decodo residential**
    and **403 restricted target on Decodo mobile**. On mobile, eBay's live player
    failed in 13/13 sessions (0 HLS 200s); on residential TUN it returned **102
    HTTP 200s in session 0** (and HLS traffic stayed modest: ~7–16 MB Chrome
    download per session, not GBs).
  - Decodo **mobile** SOCKS5 UDP is non-functional: `gate.decodo.com:7000`
    refuses `UDP ASSOCIATE` (`reply=2`); `socks5-gate.decodo.com:10000` accepts
    `UDP ASSOCIATE` (`reply=0`) but delivers **0** UDP packets back over 12s.
  - Your Decodo **residential** proxy user (`<residential-user>`) is **still active** despite
    cancellation: HTTP CONNECT and SOCKS5 TCP work. On
    `socks5-gate.decodo.com:10000` with sticky `session-<tok>` username, HTTP/3
    QUIC over SOCKS5 `UDP ASSOCIATE` (`ATYP=domain`) succeeded (`http=http/3`) and
    the **UDP exit IP equaled the TCP exit IP** on the same session token.
    However non-443 UDP ports (53, 19302, 3478) timed out (port policy).
  - STUN on **UDP 443** works through Decodo residential SOCKS5 UDP
    (`stun.cloudflare.com:443` and `stun.nextcloud.com:443` replied); 19302 and
    3478 timed out. TCP 3478 CONNECT gets Decodo `403` restricted target.
  - Decodo `socks5-gate` UDP relay **latency** measured via 10 STUN datagrams:
    10/10 replies arrived but with RTTs spanning ~350–3502 ms (median ~1750 ms,
    spaced ~350 ms apart), which starves Chrome QUIC handshakes and tight WebRTC
    STUN timers.
  - Underused Decodo mobile parameters (official docs, work on current plan):
    `asn-<num>` carrier ASN targeting (**do not combine with `country`** in
    username: `user-USER-asn-20057-session-...`; US carrier ASNs: AT&T Mobility
    `20057`, T-Mobile US `21928`, Verizon Wireless `22394` / `6167`), `zip` 5-digit
    ZIP targeting, `geohash`, `session_lookalike-<id>` (replacement IP matches
    city/ISP/device platform or fails with `502`), and `session_iplock` (keeps IP
    from rotating to a new one if the exit device drops — prevents silent
    mid-session IP changes). Sticky SOCKS5 requires `session` in username and
    `gate.decodo.com:7000` (not country endpoints).

## Pacing v1, net_tuning v2, and interleaved Batch 1 (mobile netns)

Code additions (opt-in params keep legacy behavior unchanged):

- `pw_runner.py`: `pacing_profile="paced_v1"` adds in-flight request tracking and
  quiet-window waits (`min_dwell` 7–11s per stage plus mouse/scroll movement,
  sensor-host request completion checks with bounded timeout), a 3.5–6.5s pause
  with mouse movement before reloading a 403 home page, skipping duplicate
  `home_before_search` navigation when the header search box is already visible,
  and a final network settle before cookie export. Also supports optional
  `autoplay_policy` param (whitelist) and includes both
  `stun.l.google.com:19302` and `stun.cloudflare.com:443` in the WebRTC post-check.
  `legacy` (default) is unchanged.
- `transparent_decodo_chrome.py` + `pw_ns_supervisor.py` `--net-tuning v2` (default
  `v1` unchanged): inner relay also listens on TCP `3478` and `5349` so fake-IP
  SYNs on those ports tunnel via Decodo `CONNECT host:port` rather than loopback
  RST; netns `INPUT` DROP rules on `lo` to `198.18.0.0/15` silently blackhole
  non-DNS UDP and non-tunneled TCP (no instant kernel ICMP/RST); DNS type 65
  (`HTTPS`) queries are forwarded asynchronously to LAN upstream and answered
  with `ipv4hint`/`ipv6hint`/`ech` SVCB keys stripped (records whose `mandatory`
  list requires dropped keys are omitted).
- `pw_netlog_ingest.py` merges Chrome NetLog rows (`http_response` with status,
  method, proto, tunnel_status; `chrome_net_error` with NetLog error names;
  `socket_net_error`) via exact `timeTickOffset` wall epochs, uses
  `session-info.json` `tunneled_tcp_ports`/`net_tuning` for loopback outcome labels,
  and records per-host tunnel `bytes_sent`/`bytes_recv` in summary
  (`tunnel_total_mb_sent`, `tunnel_total_mb_recv`, `bandwidth_top_hosts_mb`).
  `pw_ref_netlog.py` `build_tun_network_log_rows` builds NetLog rows for TUN runs.
- New outer scripts: `pw_ab_netns_runs.py` (randomized complete-block interleaved
  A/B, `network_log_profile='netns_full_v2'`, `action_type='pw_ab_netns_session'`,
  skips own-exit Carl pre-checks so jars aren't pre-burned, cross-exit checks only
  on winning jars), `summarize_pass_fail.py` (`--action-type ...`),
  `pw_tun_supervisor.py` + `pw_tun_ebay_runs.py` (`action_type='pw_tun_session'`,
  `network_log_profile='tun_netlog_v1'`).
  Polkit rule `50-carl-pw-ns.rules` now also allows passwordless
  `pw_ref_supervisor.py` and `pw_tun_supervisor.py`. Pre-v2 root helpers are backed
  up under `/usr/local/lib/carl-ebay/backup-pre-v2-20270101123818`.

Interleaved Batch 1 (Decodo mobile, randomized blocks, effectively sequential
because `read_handle_state` was only called on exited handles — `read_handle_state`
now runs on all active handles in `pw_ab_netns_runs.py`):

- `legacy_v1` (n=4): **1/4 Chrome search pass**; that winner also passed
  cross-exit Carl 2-query on a fresh mobile exit. `ak_aborted` (`/jhUKic` failures)
  mean 0.75 (0 in 2/4). It had 4 ThreatMetrix `online-metrix` HTTP 200s, 20 UDP 3478
  packets (all failed locally on v1), and **1 Akamai sensor POST aborted** — still
  passed search and cross-exit Carl.
- `paced_v1` (n=4): **0/4 Chrome search pass**, `ak_aborted` mean **0.00** (0 in
  4/4). Pacing eliminated Akamai sensor POST aborts on Decodo mobile but did not
  improve search pass in this window. All 9 sessions had `home_initial` 403 →
  reload 200. PerimeterX `perfdrive` HTTP 200s occurred in all 9; `online-metrix`
  HTTP only ran in the 1 pass session.
- Bandwidth: ~8–17 MB relay download per Chrome session (~0.08 GB mobile traffic
  for the 8-session batch). NetLog per-session HTTP statuses showed Akamai
  `/jhUKic` POSTs returning `200`/`202` in failing sessions too — Akamai 200/202
  responses do not imply eBay search admission.

Interleaved Batch 2 (Decodo residential over plain HTTP CONNECT netns, 4 sessions
`legacy_v1_res` / `paced_v1_res`, `--per-arm 2`):

- `legacy_v1_res` **1/2 search pass** (`71.114.57.141`); its jar also passed
  cross-exit Carl 2-query on a fresh mobile exit (`47.156.225.96`, 2×200 usable
  results). `paced_v1_res` **0/2 search pass** (`ak_aborted` mean 0.00 vs 1.00 on
  legacy). Bandwidth ~12–15 MB recv per session.
- Combined HTTP CONNECT netns (`legacy` n=6: 2/6 pass vs `paced` n=6: 0/6 pass;
  Fisher exact two-sided p ≈ 0.45, not statistically significant at this n).
  **Every Chrome search winner's jar tested today (2/2 in these batches, plus
  2/2 in the earlier smoke) also passed cross-exit Carl queries on fresh mobile
  exits** — cross-exit portability of good Chrome jars keeps holding.
- Root `pw_ns_supervisor.py` now supports `--exit-type residential` (username
  `user-<residential-user>-country-us-session-<token>-sessionduration-60`, residential
  password file) and is installed + passwordless.

MASQUE gateway probes on Decodo residential (`masque-gate.decodo.com:42000`,
non-marketplace STUN targets only, official `quic-go` client pattern verbatim):

- QUIC + HTTP/3 handshake succeeded (`status=200` on CONNECT-UDP for UDP 443
  target `stun.cloudflare.com:443`), but **0/5 STUN datagrams came back** (and 0
  datagrams also via `aioquic` H3 datagram client). Non-443 UDP port 19302 was
  refused at CONNECT-UDP with **HTTP status 403** (`stun.l.google.com:19302`).
- So neither Decodo MASQUE nor `socks5-gate` SOCKS5 UDP gave clean, low-latency
  arbitrary-port UDP on our account. For UDP 3478/19302 on Decodo, compliance
  port unblocking is required; alternative providers (Litport/Proxy-Seller)
  advertise open non-443 UDP without Decodo's default port whitelist.

`pw_ns_supervisor.py --asn` is installed in `/usr/local/lib/carl-ebay/` (`pw_ab_netns_runs.py` arms `asn20057_v1`, `asn21928_v1`, `asn6167_v1`; ASN `22394` currently has 0 matching mobile exits on Decodo). Also `read_handle_state` runs on all active handles so `--parallel` works as requested.

## TUN netns via sing-box SOCKS5 TCP+UDP (Decodo residential)

Architecture (passwordless root supervisor `pw_tun_supervisor.py`):

- Netns with normal NAT for root `sing-box` only. `iptables-legacy` `OUTPUT` for
  **non-root** allows only `lo` and `tun0` (`-j DROP` catch-all): Chrome cannot
  leak any TCP/UDP/DNS packet directly via host veth.
- Chrome has **no proxy flags and no fake-IP**. Netns `resolv.conf` points to
  `1.1.1.1`, captured by TUN and hijacked by `sing-box` DNS module (`hijack-dns`),
  answered via **DoH (`1.1.1.1` over TCP 443 through the proxy outbound)** so DNS
  uses TCP 443 and avoids Decodo's UDP 53 block.
- `sing-box` 1.14.13 `tun` inbound (`stack: system`, MTU 1400, `auto_route`,
  `strict_route`) → `socks` outbound (`version: 5`) to
  `socks5-gate.decodo.com:10000` carrying TCP CONNECT and UDP `UDP ASSOCIATE`.
  Config file `sing-box.json` (mode `0600` root) is deleted by `cleanup()` on exit.
- `sing-box` 1.14 gotcha: `{"type":"direct"}` outbound with no fields errors with
  "detour to an empty direct outbound makes no sense" when referenced via
  `detour` — omit `detour` on local UDP DNS instead. Also unprivileged user
  namespaces (`unshare -Urn`) fail on this host (`uid_map` EPERM), so root netns
  via polkit is required for TUN.

Results:

- Non-eBay verification (`pw_tun_inner_verify.py`): Chrome default WebRTC policy
  loaded `cloudflare-quic.com/cdn-cgi/trace` with **`http=http/3`** (native H3 over
  TUN → Decodo residential UDP) from trace IP == browser exit IP, and WebRTC
  gathered `host` + `srflx` candidates with **`srflx` == exit IP** and no non-exit
  public IP. NetLog `http_response` rows independently showed `proto='h3_quic'`.
- Four eBay sessions on Decodo residential TUN (`pw_tun_session`, 2 `legacy_v1` +
  2 `paced_v1`, natural WebRTC): **0/4 search pass**. All 4 followed
  `home_initial 403 → reload 200 home_ok → browse_category 403 → home 200 →
  search_1 403`. Yet WebRTC `srflx == exit_ip` held in **3/4** with 0 non-exit
  public candidates, HLS `live.us.shoplive.cloud` returned HTTP 200s (102 in
  session 0), Akamai `/jhUKic` aborts were near zero (0, 0, 0, 1), and bandwidth
  stayed low (~8–16 MB Chrome download per session).
- H3 QUIC did not complete to eBay CDNs in those TUN runs: QUIC sessions were
  attempted after `alt-svc: h3` headers but ended with
  `QUIC_CONNECTION_CANCELLED` / `QUIC_NETWORK_IDLE_TIMEOUT` and fell back to TCP,
  consistent with the ~1.7s median Decodo residential SOCKS5 UDP relay latency.
  WebRTC STUN on 443 succeeded within 4.5s in 3/4 sessions.
- Conclusion supported by these controls: on Decodo's current mobile and
  residential rotating pools, exit IP reputation/admission is the dominant
  driver of search `403`s — fixing script pacing (which eliminated Akamai aborts),
  live-player HLS failures (fixed on residential), or WebRTC srflx matching the
  exit IP did **not** rescue failing exits. Separately, our single winning mobile
  jar worked cross-exit from Carl on fresh IPs, so Chrome-minted jars remain
  valuable once minted on a passing exit.

### ASN-targeted mobile A/B (option 3 run — `pw_ab_netns_session` with `asn`)

`pw_ns_supervisor.py --asn` installed (polkit passwordless `pw_ns_supervisor.py`).
Arms `asn20057_v1` (AT&T Mobility), `asn21928_v1` (T-Mobile US), `asn6167_v1`
(Verizon Cellco — ASN `22394` returned `502 couldn't find a suitable exit node`
on every preflight and had 0 available exits on our mobile plan at run time).
Username uses `user-<mobile-user>-asn-<num>-session-<tok>-sessionduration-60`
(without `country`, per official docs). 6 sequential randomized-block sessions
(`legacy` pacing, `net_tuning v1`, fresh empty jars per session):

| Requested ASN | Chrome search pass | Exit IPs / details | Cross-exit Carl (2q per job) |
| --- | --- | --- | --- |
| `20057` AT&T Mobility | **2/2** | Both random tokens/ports landed on same exit `166.137.115.17` (`AS20057`). Run 1 home 403→reload 200, searches 200; Run 2 home 200 first try, searches 200 | **3/3 jobs pass** (S3 1 fresh job, S4 1 fresh job, S3 follow-up cross at +5.4 min after S3 ended — all 200/200 on different fresh targets, incl. Verizon and T-Mobile Carl targets) |
| `6167` Verizon (Cellco) | **1/2** | `174.201.112.103` home 200 first try + 2 searches 200; `97.243.228.98` home 403 / search 403 | Winner jar failed **0/3 jobs (0/6 queries, all 403)** across 3 distinct fresh target IPs — Chrome pass did not predict Carl cross-exit portability for this jar |
| `21928` T-Mobile US | **0/2** | `172.59.223.206` and `172.59.98.47` (`AS21928`) both home 403 / search 403 | Not checked (0 Chrome winners) |

Takeaways:

- ASN targeting works on `gate.decodo.com` `11000–19000` ports with
  `sessionduration-60`. Repeated AT&T `20057` draws converged on the same single
  exit IP across different tokens and gateway ports — suggesting a very small
  currently-online matching exit subset, and that specific IP was clean for two
  back-to-back Chrome sessions with independent jars plus delayed cross-exit Carl.
- **Chrome search pass alone did not guarantee Carl cross-exit portability**
  (Verizon `6167` winner failed all 3 cross targets, while AT&T `20057` winners
  passed all 3 cross targets). Screen jars with 2-target Carl checks before
  counting them as good for Carl — cross-failure on 1 target can be a bad target
  exit, cross-failure on 3 independent targets is strong evidence against the jar.
- Sample size is 2 Chrome runs per ASN (and AT&T's 2/2 was 1 physical IP drawn
  twice) — promising direction for cheap ASN-based exit screening with Carl,
  not a proven universal ranking of ASNs.

## Alternative proxy / VPN candidates with official-doc evidence

- **Litport** (<https://litport.net/udp-proxies>, <https://litport.net/pricing/residential-proxies>,
  <https://litport.net/vpn>, <https://litport.net/docs/ppg-proxies>):
  - `kilo` residential pool **$1.19/GB** with **SOCKS5 UDP ASSOCIATE**; pay-as-you-go
    top-up from **$5**, no monthly term, unused credit rolls over. ISP pool UDP
    $0.99/GB; mobile $5.49/GB.
  - **UDP allowed to any destination port** except SNMP, NetBIOS, SIP, SSDP,
    memcached — so **UDP 3478 (TURN) and UDP 19302 (STUN) are not blocked by
    default** (unlike Decodo's 80/443 default).
  - **Free WireGuard VPN profiles** linked to a proxy (profile carries TCP + UDP,
    DNS inside tunnel, IPv6 refused inside tunnel → Chrome H3 and WebRTC exit via
    proxy IP without browser proxy flags). Caveat from official VPN doc: over
    VPN profiles TCP non-standard ports are closed by default (SOCKS5 UDP ports
    have the open-port policy above); use netns kill-switch because their default
    WireGuard profile lacks an enforced kill switch.
  - Per-proxy **hard traffic caps (`allowanceBytes`) and expiry (`expiresAt`) via
    API** — can cap each test proxy at e.g. 0.2 GB so a session can never burn
    GBs. Also optional proxy cache where cache-hit static bytes are free.
  - Caveats: `kilo` is described on their site as a "medium size proxy provider
    partner" pool; verify eBay pass rate and TCP 3478 policy on a $5 top-up with
    caps before scaling.
- **Proxy-Seller** (<https://docs.proxy-seller.com/api-v2/residential-proxy/http-3-udp-over-socks5>,
  <https://proxy-seller.com/residential-proxies/>):
  - Full **SOCKS5 `UDP ASSOCIATE` on every residential list** with same
    host/port/login/password (`res.proxy-seller.com` or `us.res.proxy-seller.com`
    10000–10999; relay UDP ports 30000–39999). Official docs show UDP **DNS on
    port 53** working (so non-443 UDP ports are supported) and HTTP/3 and WebRTC.
  - Official docs explicitly show the exact architecture we built: `sing-box`
    `tun` inbound + `socks` outbound with UDP enabled so Chrome uses H3 without
    knowing a proxy exists. Also publishes a pure-stdlib Python `UDP ASSOCIATE`
    test script.
  - Price: "Test it out" $3.5/GB (30-day validity), volume plans from $1.45/GB with
    no monthly lock-in; FAQ offers refund within 24h of purchase. Official docs
    flag two caveats to test first: **"A UDP session can get a different exit IP
    than TCP connections on the same port"** (must verify sticky session pins
    UDP+TCP to same IP for us) and requires UDP from client to gateway ports
    30000–39999.
- **Oxylabs** (<https://developers.oxylabs.io/products/proxies/residential-proxies/protocols>):
  - Residential SOCKS UDP on dedicated entry `socks.pr.oxylabs.io:7777` and
    **MASQUE** (`masque.oxylabs.io:50000`, QUIC UDP port 50000, RFC 9298
    CONNECT-UDP) explicitly listing WebRTC and DNS `53/udp` use cases and
    official Go/C#/Java H3 client repos. Session/location params in username work
    identically on MASQUE and SOCKS UDP.
  - Caveats: non-80/443 TCP ports require compliance verification via
    `support@oxylabs.io`; Google restricted for UDP; docs warn Chrome doesn't
    support SOCKS5 proxy auth and some targets identify SOCKS5 traffic (so use
    TUN/VPN, not browser proxy settings); enterprise pricing/minimums tend to be
    higher (verify current trial/minimum before purchase).
- **NodeMaven** (feature described on NodeMaven blog <https://nodemaven.com/blog/nodemaven-vs-instant-proxies/>
  and Multilogin partner review <https://multilogin.com/review/nodemaven-multilogin/>):
  - Specific differentiator aimed at "pre-burned Decodo exits": built-in **IP
    Quality Filter** screens fraud score / blacklists before assigning an IP to a
    session (vendor reports ~95% clean rate claim — treat as vendor claim, not
    Akamai's score). Sticky sessions reported up to 24h. Third-party reviews
    mention a ~$3.50 trial (verify on official checkout before buying).
  - Caveat: external fraud-score DBs (IPQS/Scamalytics) do not equal eBay/Akamai's
    internal IP reputation score; must A/B measure eBay pass rate directly.
- **Residential-IP VPNs** (WireGuard carries UDP natively — H3 and WebRTC work from
  the tunnel exit IP, with real NAT-like UDP behavior):
  - **Windscribe static Residential IP** (official page
    <https://windscribe.com/features/static-ip>): residential-ISP appearance in 3
    US/Canada locations, shared with a handful of users ("usually less than 10"
    per IP), permanent port forwarding (ports >1024). Reviews cite ~$8/mo static
    residential add-on on top of Pro ($69/yr) — verify current checkout price.
    Static single IP = good for sticky identity, poor for parallel multi-exit
    sampling; <10 co-users still means other users' traffic affects reputation.
  - **TorGuard residential IP add-on** (multiple reviews, e.g.
    <https://www.thehightechsociety.com/best-residential-vpn/>): residential ISP
    blocks (reviews cite Spectrum etc.), WireGuard configs, ~$7–8/mo add-on on top
    of VPN subscription (verify current price, ASN, and whether exclusive vs
    shared before buying; no-refund reputation on residential add-ons in reviews).
  - Generic "dedicated IP" VPNs (NordVPN, Surfshark, PIA, ProtonVPN, Mullvad) are
    **datacenter ASNs** — not residential exits; don't buy them expecting
    residential IP reputation.

## Experiment journal schema v4 (2027-01-01) — absence semantics and read views

Schema v4 section (live journal has since also applied additive v5 below and is now at `user_version = 5`) (`integrity_check ok`, `foreign_key_check`
clean; row counts on `activities`, `network_logs`, `cookie_jars`, `exits` unchanged by
migration; 10 tests in `src/carl/_tests/test_experiment_journal.py` passing, `ruff` and
`basedpyright` 0 errors). Fresh installs and upgrades run the **same `_MIGRATIONS[2..4]`
steps** from a pure v1 `_SCHEMA` base, and tests assert fresh and migrated `sqlite_master`
table/view DDL are byte-identical.

Operational note on migration timing: the live DB first migrated automatically on the
first v4 `ActivityJournalStore` open (post-longevity recheck batch `post_longevity_recheck`
at `2027-01-01T19:14:41Z`, after the longevity batch had ended). A snapshot copy taken
later was initially misnamed `journal-pre-v4-backup.sqlite3`; it was renamed
`journal-v4-snapshot.sqlite3` (mode `0600`) and an append-only `data_quality` observation
records the correction instead of editing past observation rows. The untouched pre-v2
v1-schema baseline remains `journal-pre-v2-untouched.sqlite3`.

Unified **"what does NULL / no data mean"** contract (module docstring in
`src/carl/io/experiment_journal.py` also documents it):

- Measured values never encode unknown as `0`; `NULL` = unknown / not measured.
- **`activities.jar_tracking`** (NOT NULL, exact content backfill pre/post v4, plus
  optional override kwarg on `record_activity`) makes `output_jar_id IS NULL` explicit:
  - `'full_snapshot'` — both input and output cookie snapshots recorded (`cookies_changed`
    says 0 unchanged vs 1 changed).
  - `'output_only'` — output snapshot recorded without input.
  - `'input_only_out_unrecorded'` — input jar known, output not captured (legacy cross
    checks / disposable wreq calls; whether cookies changed is unknown).
  - `'base_only_unexported_wreq'` — specific pre-fix `jar_longevity_query` rows (all 119 on
    live DB verified) where wreq's in-memory jar mutated unexported and rows point to base.
  - `'not_applicable'` — non-network or batch rows without jar refs; `'none_recorded'` —
    both jar refs absent on other rows. Callers can pass explicit labels such as
    `'output_not_captured_by_design'`.
- **`network_logs.http_status`** is origin HTTP status on `http_response` rows (backfilled
  from `upstream_status`; new rows populate `http_status` and keep `upstream_status` as
  compatibility mirror). Proxy CONNECT status stays in `upstream_status` on
  `tunnel` / `connect_fail` rows.
- **`network_logs.resource_type`** (backfilled from `data_json.resource_type` where present,
  e.g. `chrome_request_failed`) NULL is explained by `v_network_logs_enriched.resource_type_meaning`
  joined with the new **`network_log_profiles`** capability table:
  - `'present'` — value recorded (`resource_type` non-null).
  - `'not_applicable_event'` — non-HTTP-request event (e.g. `packet_drop`).
  - `'not_captured_by_profile'` — `http_response` on pre-v4 profile with
    `captures_http_resource_type = 0`.
  - `'no_profile_capabilities_recorded'` — session has `network_log_profile` NULL or an
    unregistered profile (uninstrumented / unknown capability set).
  - `'captured_but_no_value_recorded'` — profile captures it but this row had no value.
  New runs use profiles `'netns_full_v3'` and `'tun_netlog_v2'` registered via
  `journal.register_network_log_profile(..., captures_http_resource_type=True)`. Note
  `resource_type` on `http_response` holds NetLog `request_type` strings (e.g. `'main_frame'`,
  `'other'`) whereas `chrome_request_failed` holds Playwright resource types (`document`,
  `xhr`, etc.) — distinguish by `source` (`'netlog'` vs `'chrome'`).
- **`network_logs.noise_class`** is a non-destructive label, never a filter on write: raw
  `network_logs` keeps 100% of rows. Backfilled with exact row predicate
  (`event='packet_drop' AND outcome='dropped_policy' AND transport='tcp' AND uid IS NULL`)
  to `'socketless_gateway_tail'` (~8k rows). `NULL` `noise_class` has identical meaning
  pre/post v4 because backfill is predicate-based, not migration-timestamp-based. Views:
  `v_network_logs_enriched` (all rows, adds resolved session `network_log_profile`,
  session context, `profile_captures_*` flags, and `resource_type_meaning`) and
  `v_network_logs_high_signal` (`WHERE noise_class IS NULL` — documented filter, never
  silently deletes from base table).
- **IP metadata (`ip_observations` table + `record_ip_observation`)**: stores
  `(ip, observed_at_utc, source, asn, as_org, country, extra_json)` with real lookup time
  (`observed_at_utc` formatted via fixed-width `%Y-%m-%dT%H:%M:%S.%fZ` for safe lexicographic
  comparison). Pre-v4 rows have **no** synthetic ASN backfill (looking up a dynamic IP's
  ASN later would mislabel historical activity). `v_session_summary.exit_asn` uses an ASOF
  join (`latest observation <= activity.started_at_utc`) plus `exit_asn_meaning`
  (`no_exit_ip`, `no_ip_observation_at_or_before_activity`, `recorded`). Test verifies a
  later observation at `t+100s` does not attribute to an activity at `t`.
- **`assessments` and `observation_links` validation**: `assessments` gains nullable
  `supersedes_id` and `extra_json` (default `'{}'`). Pre-v4 `supersedes_id` stays `NULL`
  (supersession not recorded, not inferred from prose), so both old assessments remain in
  `v_assessments_current` (non-superseded rows). `record_assessment` validates all non-null
  `activity_id`/`jar_id`/`exit_id`/`supersedes_id` exist inside the transaction (raises
  `ValueError` and rolls back cleanly). Observation links validate existence for
  table-backed types (`activity`, `jar`, `exit`, `observation`); `'group'` labels remain
  allowed without FK target.
- **Jar summary NULL semantics**: `v_jar_summary.pass_rate` is `NULL` when
  `measured_activity_count = 0`, paired with `pass_rate_meaning`
  (`no_measured_activities` vs `measured`) so "never measured on Carl" is never confused
  with "0% pass rate".

Read views (query via `experiment_journal_cli.py query "SELECT ... FROM v_..."` or
`open_journal_readonly`):
`v_session_summary`, `v_jar_summary`, `v_network_logs_enriched`,
`v_network_logs_high_signal`, `v_assessments_current`.

Still not in v4 (deliberate, needs separate decision): including `sameSite`/`partitionKey`
in jar identity hashes (would fork jar IDs vs pre-v4 rows), SameSite mapping in Carl's
`seed_wreq_jar` (core Carl change, needs own tests), merging `parent_lineage_id` semantics
(use `is_network=False` `merge_jars` activity DAG with `input_jars` positions instead), and
committing currently-untracked journal/harness files to git.

## Gentle jar longevity at 2 searches/min (2027-01-01)

Runner: `scratch/browser-cookie-metadata/jar_longevity_runs.py`, journal batch
`jar_longevity_batch` (action types `jar_longevity_strand`, `jar_longevity_query`).
Chrome-minted jars used from Carl `wreq` (`seeded_wreq_session`, `ebay_anonymous` stack)
on **cross-exit Decodo mobile sticky target exits** (one pinned target IP + port per
strand, `sessionduration-60`, distinct across strands and from origin IPs), fixed
wall-clock schedule of **1 query start every 30s (2 searches/min per strand)**, one open
wreq session per strand so in-memory cookies update from `Set-Cookie`, rotating through
10 query terms, max 30 minutes, early stop on 3 consecutive non-`worked` queries.

| Strand / jar | Initial jar age | Outcome under 2/min on pinned target | Fresh-target diagnostics / recheck |
| --- | --- | --- | --- |
| A_S3 (`b1419d98…`, 70 cookies, `ns1=True`, origin AT&T `20057` IP `166.137.115.17`) | 21.8 min | **47 consecutive `200` usable_results (60 listings each)**, then queries #47–#49 `403 error_page` at `19:11:54.995Z`–`19:12:55Z` (50 queries total, 47 ok) | Same jar on fresh target `99.42`/`69.222…` diag failed `2×403`; post-batch recheck ~3 min after last failed query also `403,403` on fresh IP → burned jar (not just a 90s wave) |
| B_S4 (`f7b9d5ab…`, 70 cookies, `ns1=True`, same origin IP as A_S3) | 20.4 min | **47 consecutive `200`**, then queries #47–#49 `403` starting at `19:11:54.975Z` — **within 20 ms of A_S3's first failure** | Same outcome: failed on fresh target immediately and in recheck ~3 min later |
| C_smoke_old1 (`56f1bc52…`, 69 cookies, `ns1=True`, 3.2h-old smoke jar) | 192.5 min (~3.2h) | **16 consecutive `200`**, then 3 consecutive `403` on pinned target over ~90s (`18:56:25`–`18:57:25Z`); stopped early at ~9.5 min elapsed | Immediately after stop, `2×200` on fresh target (`ok=True`); also `200,200` in post-batch recheck → **jar not dead** — target-pair/session-specific failure |
| Idle control S2 (`d6adfa60…`, 96 cookies, `ns1=True`, not queried between start/end spot checks) | 191.6 min (~3.2h) | Not subjected to 2/min load; spot checks only | Spot-start passed `2×200`; spot-end at 216.5 min passed on fresh target; post-batch recheck also `200,200` — **still good at ~3.6+ hours old** |

Observations (recorded with exact timestamps; age labels above derived from DB timestamps):

- **Idle wall-clock age over hours was not what killed jars.** Both ~3.2h-old jars survived
  to >3.6 hours old and were still passing cross-exit Carl checks afterward.
- **Under sustained 2/min reuse, the two sibling AT&T jars died together on a near-exact
  query count and instant:** both had 47 consecutive successes and first failed at query
  index 47 within **20 ms** of each other (`19:11:54.975Z` vs `.995Z`), ~23.5 minutes into
  the run, despite using **two different target exit IPs**. Their origin IP
  (`166.137.115.17`) and mint cookies shared lineage; consistent with a shared jar/lineage
  risk budget or correlated expiry rather than independent per-exit failure. Mechanism is
  a hypothesis, not proven fact.
- **Failures on one target exit do not prove jar death (S1 counterexample):** S1's 3×403 on
  one target did not repeat on fresh targets (passed within ~12s and ~17 min later). Rule:
  only declare a jar burned after fresh-target verification (e.g. 2 queries on each of 2
  independent fresh targets), and check target health with a different known-good jar on
  that same target to distinguish jar burn from target-exit burn. Note on the A/B strands,
  our "other jar" diagnostic used the *sibling* jar which had also just burned, so it could
  not independently clear target health; future diagnostic should pick a jar from a
  different origin (e.g. an older smoke jar) or anonymous Carl baseline.
- **Caveat on pre-v4 chain data:** all pre-fix `jar_longevity_query` rows are explicitly
  tagged `jar_tracking='base_only_unexported_wreq'` because the first script version did
  not export wreq's evolving cookie jar after each query. The script has now been updated
  (not re-run for 30 min yet) to use `tracked_seeded_wreq_session` + Carl's
  `export_wreq_jar(jar, visited_hosts)` after every query, chaining `output_jar_id` → next
  `input_jars` (`jar_tracking='full_snapshot'`) and `journal.finish_activity` to close
  strand rows. Future runs also use an unrelated reference jar (not the failing jar's sibling)
  for target-exit health in `diagnostics`.

## Cookie attributes table (schema v5, 2027-01-01) — `sameSite` metadata without hash fork

`sameSite` had not been stored in `cookie_jars.cookies_json` earlier because runners passed
`normalize_cookies_for_wreq(...)` (which drops `sameSite`) into `record_activity`. Full
Playwright exports on disk (`steps.json` `cookies` and `cookies-final.json`) **did still
contain `sameSite`** for recent Chrome runs. `partitionKey` (CHIPS) was **not** captured in
Playwright exports and is not exposed on `wreq.Cookie` attributes in this `wreq` binding
(`same_site_lax` / `same_site_strict` booleans exist instead). Schema v5 adds
`jar_cookie_attributes` + `record_cookie_attributes` (non-destructive COALESCE upsert,
aligned to stored domain/path strings, jar IDs and `content_sha256` unchanged) plus
`v_jar_summary.cookie_attrs_coverage_meaning` (`not_recorded`, `partial`,
`all_cookie_keys_present`, `empty_jar_no_attrs`).

Live backfill result on this journal: 333 jars recovered `sameSite` from hash-verified
`steps.json` plus 535 from existing `cookies_json` fields (union coverage counts `{'all_cookie_keys_present': 656, 'empty_jar_no_attrs': 1, 'not_recorded': 321, 'partial': 212}`).
Across attribute rows, recorded `same_site` values kept verbatim are: `Lax` (10308),
`None` (2937), `Strict` (552), plus raw values `'no_restriction'`
(3687) and `'unspecified'` (11373) from existing
`cookies_json` entries — `'no_restriction'`/`'unspecified'` are preserved raw observations
rather than normalized away, so downstream analysis can interpret them. Jars with
`cookie_attrs_coverage_meaning = 'not_recorded'` (321) lack recorded
`sameSite` and are never defaulted to `'Lax'`.

CHIPS `partitionKey` capture (added after v5): `fetch_cdp_cookies(cdp_session, urls=None)`
in `carl.io.experiment_journal` reads cookies via CDP `Network.getCookies` on a page CDP
session (`Storage.getCookies` on a *page* target returned `[]` in live Chrome checks, whereas
`Network.getCookies` returned CHIPS `partitionKey`). `merge_cdp_cookie_metadata(cookies,
cdp_cookies)` in `carl.core.experiment_journal` overlays `partitionKey` (and `sameSite` only
when absent) matched on `(name, normalized domain, path)`; pass its result to
`record_cookie_attributes(jar_id, merged, source=...)` rather than re-hashing it, keeping
`content_sha256` unchanged. Verified live on branded Chrome against a loopback `Partitioned`
cookie: `partition_key` and `same_site` landed in `jar_cookie_attributes` with identical
`content_sha256` before and after. Separately, Carl's `seed_wreq_jar` now maps `sameSite` /
`same_site` strings and `same_site_lax`/`same_site_strict` flags to `wreq.Cookie(same_site=...)`
(`wreq.SameSite.Lax`/`Strict`/`Empty`, where `Empty` serializes as `SameSite=None`; unknown or
absent values omit the directive as before).

## Litport UDP / TUN evaluation (2027-01-02)

Live test of Litport pay-per-GB pools (balance top-up $10, confirmed via API `unitsAvailable` = 10
with `unitsExpireAt` null). API key (`lit_...`) read from a local `0600` file outside the repo;
never printed or committed. Per [Litport docs](https://litport.net/docs/api/tokens) and
[PPG username grammar](https://litport.net/docs/ppg-proxies):

- Hard traffic caps via `allowanceBytes` on PPG tokens ("can stop a little short of its cap, never
  goes over it"); creates use `externalRef` idempotency keys. Left the user's pre-existing uncapped
  token (`9983736`) untouched and created two dedicated test tokens: fixed `residential-kilo`
  token (0.3 GB cap) and fixed `mobile-litport` token (0.2 GB cap).
- Username suffixes on fixed-pool tokens: `<base>_country-us_sid-<sid>_sttl-3600` (omit `_pool-`
  on fixed tokens; flexible/auth-parameter tokens require `_pool-<authKey>`). Only the **first 15
  characters of `sid`** are used; `sttl` is in seconds (1–86400 honored, default fallback 600).
  Kilo `authKey` = `residential-kilo` ($1.19/GB, `httpPort` 1337, `socks5Port` 5337, `udp` true);
  `mobile-litport` ($5.49/GB, `socks5Port` 5337, `udp` true); `isp-litport` ($0.99/GB, UDP true).
  `residential-lima` ($1.49/GB) has `udp` false. `_country-us` verified supported (`us` in
  `GET /api/v1/pay-per-gb/geo?pool=residential-kilo&level=country`).
- Root TUN helper `/usr/local/lib/carl-ebay/pw_tun_supervisor.py` extended with optional
  `--upstream-config <json path>` (`{host, port, username, password}`, mode `0600`) to point its
  `sing-box` SOCKS5 outbound at non-Decodo gateways; defaults unchanged when omitted. Updated via
  one user-approved `pkexec install`. Runners: `scratch/browser-cookie-metadata/pw_litport_tun_runs.py`
  (pure Litport, no Decodo cross-checks, in local git-ignored `scratch/`) and session-temp script
  `/data/tmp/agents/cuKRPFdfOG/litport_cross_carl_check.py` for cross-Carl checks.

### Non-marketplace protocol and containment results

- **SOCKS5 UDP ASSOCIATE on non-443 ports works (unlike Decodo):** via `hub-us-10.litport.net:5337`
  with a sticky `_country-us_sid-..._sttl-3600` username, STUN binding to `stun.l.google.com:19302`
  returned **5/5** (RTTs 193–302 ms) and `stun.cloudflare.com:3478` returned **5/5** (RTTs 187–248 ms)
  — versus Decodo where UDP 3478/19302 time out and mobile `ASSOCIATE` returns error 2. **UDP mapped
  (`srflx`) IP == TCP exit IP exactly** on both probes.
- **TCP stickiness and geo:** repeated requests with the same `_sid` returned the same exit IP;
  distinct `_sid` returned different US exit IPs. Observed carriers on non-marketplace preflights:
  T-Mobile (`AS21928`) and Cox (`AS22773`).
- **Fail-closed TUN `verify` on Litport:** US exit IP (`70.184.191.208`), WebRTC `srflx` == exit IP,
  `non_exit_public_present` false (0 home IP leak); Chrome NetLog showed QUIC/H3 ALPN negotiation.
  All 12 TUN eBay sessions below kept `tun0` fail-closed non-root routing with no proxy flags.

### Chrome TUN eBay results (`paced_v1`, natural Chrome 159, no proxy flags)

| Pool | Chrome search pass | Step pattern | Exit ASNs observed | Charged spend |
| --- | --- | --- | --- | --- |
| `residential-kilo` US (6 sessions, 6 fresh `_sid`) | **0/6** | All 6 `home_initial` 403 `Error Page` → `home_reload_1` 200 home; `browse_category` 2/6 200 (4 403); `search_1` 6/6 403 `Error Page` | Comcast `AS7922` (4), Optimum `AS6128` (1), Spectrum `AS11427` (1) — real US cable ISPs | **$0.152** (~$0.025/session) |
| `mobile-litport` US (6 sessions, 6 fresh `_sid`) | **1/6** | Winner exit had `home_initial` **200 first try** (no reload step), `browse_category` 200, `search_1` **200 usable_results (62 listings)**, `search_2` **200 usable_results (62 listings)**. Other 5: `home_initial` 403 → reload 200, search 0/1 (`403`) | Winner `107.77.222.126` = **AT&T `AS7018`**; losers: T-Mobile `AS21928` (4), Verizon `AS6167` (1) | ~**$0.69** incremental (`unitsAvailable` 9.85 → 9.16 before cross-Carl) |

- **Cookie markers after winner:** Litport winning jar (`66e4ea05-…`, 56 cookies) has **`ns1=True`,
  `tmx_guid=True`, `__gads=True`** — same markers as Decodo AT&T winners (`b1419d98…`, ~70 cookies).
  Cross-check with step jars on AT&T `pw_ab_netns_session` `bb004fac…` confirms `ns1`, `tmx_guid`,
  and ad-sync cookies (`casalemedia`, `pubmatic`, `rubiconproject`, `openx`) appear **after**
  `search_1`/`search_2` succeed (AT&T `home` steps also had `ns1=False`, 37–41 cookies). Missing
  `ns1` on failing sessions is a symptom of failed search, not a separate pre-search deficit.
- **WebRTC on mobile TUN:** 5/6 sessions had 1 public candidate == exit IP; 1/6 (winner, AT&T) had
  2 public `srflx` candidates (`107.77…` and `107.92…` — both AT&T mobile ranges, `107.92` carrier
  NAT secondary candidate, **not** our home IP; `exit_ip_in_candidates` true). Worth noting for
  WebRTC-based checks on cellular egress.

### Cross-exit Carl `wreq` portability of the Litport winner jar

`ProxyWreqAcquirer` (Carl's Chrome154/Linux `wreq` transport, HTTP CONNECT to Litport hub `1337`,
seeded via `seed_wreq_jar` from the Litport winner jar) on **3 fresh Litport mobile target exits**,
2 queries per target with 5s gaps (`full_snapshot` jar exports after each query in journal):

| Target slot | Target exit IP / ASN | Result |
| --- | --- | --- |
| 0 | `172.56.242.137` — T-Mobile `AS21928` | **2/2 `200 usable_results`** (60 listings each) |
| 1 | `172.56.104.215` — T-Mobile `AS21928` | **2/2 `200 usable_results`** (60 listings each) |
| 2 | `107.77.212.70` — AT&T `AS7018` | **2/2 `200 usable_results`** (60 listings each) |

**Takeaway:** Litport's UDP/networking stack is substantially healthier than Decodo's (non-443 UDP
works, UDP==TCP IP, low RTT, strong hard byte caps). On eBay admission, carrier pattern repeated
across providers: AT&T (`AS7018`/`AS20057` family) mobile exits passed Chrome search, while T-Mobile
`AS21928` and Verizon `AS6167` mobile exits mostly failed fresh Chrome — yet a Chrome-minted AT&T
winner jar **works in Carl cross-exit and cross-carrier** (even on T-Mobile target IPs that failed
Chrome directly). Total Litport spend across all tests (non-marketplace + 12 Chrome + 8 anonymous
wreq + 6 cross Carl queries) was **~$0.855**, leaving **~$9.145** on balance.

### Litport broad sweep follow-up (2027-01-02 ~01:47–02:10 UTC)

Pragmatic random-US `_sid` draws (no ASN prefiltering), capped tokens throughout:

- **Mobile Chrome TUN pass rate rises to 6/12 (50%):** first batch 1/6, second batch 5/6 (sessions
  idx 1–5 all passed both searches `200` with 62 listings each). Pool totals across all Chrome TUN:
  `mobile-litport` **6/12 (50%)**, `residential-kilo` **0/6**, `isp-litport` **0/5 completed**
  (plus 1 pre-Chrome netns DNS smoke-check failure, no eBay traffic).
- **Carrier mix on 12 mobile draws (Cymru ASN lookups):**
  - AT&T (`AS7018` and `AS20057`): 6 draws, **5 won** (`107.77.222.126` `AS7018`, `166.216.158.231`
    `AS20057`, `166.216.158.198` `AS20057`, `107.77.211.22` `AS7018`, `107.77.222.98` `AS7018` won;
    only `107.77.228.187` `AS20057` failed after reload). Across all 12 mobile sessions,
    **`home_initial` 200 predicted search pass 5/5 (100%), while initial 403 → reload 200 went
    only 1/7 (14%)** (small n=12 descriptive signal; all 5 AT&T winners had `home_initial` 200).
  - T-Mobile `AS21928`: 5 draws, **1 won** (`172.59.203.34` — passed both searches after
    `home_initial` 403 → reload 200; shows T-Mobile is not universally blocked, just lower yield).
  - Verizon `AS6167`: 1 draw, 0 won.
  - Sticky draws cluster into carrier `/24`s: `166.216.158.231`/`.198` and `107.77.222.126`/`.98`
    pairs share a `/24` and both won within each pair.
- **ISP pool low subnet diversity:** 5 completed sessions drew exits in only **two `/24` subnets**
  (`16.221.39.15`/`.48` on `AS11404`, and `216.65.155.221`/`.225`/`.230` on `AS6079`/`AS7843`, three
  in one /24). All flipped home `403`→`200` on reload and failed search `403`.
- **All 6 mobile winner jars work in Carl on cheap residential `kilo` targets:** seeded Carl
  `wreq` (`ProxyWreqAcquirer`, 2 queries with 5s gap on 1 fresh `kilo` target exit per winner)
  passed **6/6 jobs, 12/12 queries `200 usable_results` (60 listings)** on targets in Verizon
  (`AS6167`), Charter (`AS20115`), `AS33363`, `AS21565`, Comcast (`AS7922`), and `AS18683`. Winner
  jar IDs: `66e4ea05…` (also still passing at **38 min age**), `6ab44863…` (`69` cookies),
  `be6c5b2e…` (`70`), `fc0c4d2f…`, `8ab99023…`, `a122e54b…` — all `ns1`/`tmx_guid` present.
  Cross-exit Carl check earlier also confirmed winner `66e4ea05…` works on **Decodo mobile**
  targets (2/2 jobs, 4/4 queries `200`).
- **Pure Carl `wreq` without Chrome on `kilo` fails outright:** 6 fresh sessions each doing home →
  reload → 2 searches went **12/12 `403` on home+reload** and **12/12 `403` on searches** (0/6
  sessions) — unlike Chrome, Carl `wreq` alone does not flip home on reload here.
- **Traffic and cost reconciliation (via `usage` API with explicit current-day `from`/`to`; default
  `usage` window excludes current UTC day):** chargeable bytes were `kilo` **146.02 MB**, mobile
  tokens combined **244.99 MB** (125.50 + 119.49 MB for 12 Chrome sessions + cross checks), ISP
  **86.03 MB** — total **~477 MB ≈ $1.604** at pool rates, matching balance `10 → $8.396`.
  Mobile Chrome cost ~20 MB/session; at 50% yield that is roughly **~40 MB mobile traffic (~$0.22
  per good Chrome-minted jar)**. Subsequent searches on cheap kilo residential targets (at 1.19 USD
  per GB) worked 100% with those jars — practical lane is to mint on random US mobile-litport
  sessions and search on cheap targets in Carl.
- **WebRTC note on mobile TUN:** winners and several non-winners showed a second public `srflx`
  candidate in AT&T mobile ranges (`166.170.*`, `166.177.*`, `107.92.*`) alongside the exit IP —
  carrier-side NAT candidates, not our home IP (never home-ISP addresses; non-exit candidate check
  logs masked prefixes in session `data_json`).

## Minimal TUN tunnel supervisor and slim1 collection run (2027-01-02 ~15:30–16:25 UTC)

### Minimal root TUN helper boundary

The root TUN supervisor at `/usr/local/lib/carl-ebay/pw_tun_supervisor.py` was rewritten as a
generic, stdlib-only network tunnel primitive (scratch source
`scratch/browser-cookie-metadata/pw_tun_supervisor.py`, 411 lines vs the previous 474-line
marketplace-coupled version) plus an unprivileged entry script
`/usr/local/lib/carl-ebay/tun_user_entry.py` (149 lines, stdlib only, runs as `altendky`).
Related experiment pattern vocabulary lives in
[jar health and experiment patterns](jar-health-and-experiment-patterns.md).

- **What root still does:** acquire one of 2 `fcntl` TUN slot locks, create netns + veth +
  host NAT, apply fail-closed netns `iptables-legacy` rules (non-root OUTPUT allowed only to
  `lo`, uid 0, and `tun0`; everything else `DROP`), start `sing-box` TUN with a caller-supplied
  outbound, run a non-marketplace self-test (`api.ipify.org` HTTPS GET as `altendky`, retried up
  to 4 times with 3s backoff to absorb startup DNS flake), launch
  `tun_user_entry.py` as `altendky` inside the netns with a scrubbed base env (`env -i` with only
  `HOME`/`USER`/`LOGNAME`/`XDG_RUNTIME_DIR`/`PATH`, no proxy env vars), wait with timeout, and
  clean up netns/veth/NAT/iptables and lock on exit.
- **Generic upstream:** `--upstream-config <json>` accepts either SOCKS5 shorthand
  (`host`, `port`, `username`, `password`) or a full sing-box `outbound` JSON object under key
  `outbound` (its `tag` is forced to `proxy` and route `final` points at `proxy`). Root reads no
  Decodo or Litport credential files and constructs no provider-specific sticky usernames.
- **Credential lifetime on disk:** root writes `sing-box.json` mode `0600` atomically and
  **unlinks it as soon as `tun0` is up and running, before the unprivileged self-test or user
  script runs** (sing-box already loaded config into memory). Caller upstream JSON lives in the
  user-private credential dir mode `0600` and is unlinked by the caller in `finally`.
- **User space (`tun_user_entry.py`):** invoked via `/usr/bin/python3 -I` as `altendky` inside the
  netns. With `--compositor` it starts a private `dbus-daemon` and headless GNOME Wayland
  compositor (`wayland-tun-<hex>`, `--virtual-monitor 2021x1137`, `GSETTINGS_BACKEND=memory`),
  then runs `[--python, --user-script, --params-file, --work-dir]` and enforces `--timeout`
  (kills process group on expiry) and terminates compositor/dbus process groups in `finally`.
- **Polkit scope narrowed:** `/etc/polkit-1/rules.d/50-carl-pw-ns.rules` now passwordless-allows
  only `/usr/local/lib/carl-ebay/pw_tun_supervisor.py` (previously also allowed
  `pw_ns_supervisor.py` and `pw_ref_supervisor.py`; those still work via normal interactive
  polkit auth). `49-carl-ebay-ns.rules` (`supervisor.py`) was left unchanged. Backups of the old
  supervisor and polkit rule are in `/usr/local/lib/carl-ebay/backup-pre-slim-*` and local agent
  temp. Note `pw_tun_supervisor.py` CLI changed to `--upstream-config`, `--params-file`,
  `--user-script`, `--python`, `--timeout`, `--label`, `--compositor`, `--no-selftest` (old
  `--exit-kind`/`--token`/`--mode`/`--runner-script` flags removed).
- **Smoke test (non-marketplace):** full run with `--compositor` finished in **6.83s** wall;
  user-script `api.ipify.org` IP matched self-test `expected_exit_ip` (`99.35.229.186` kilo
  exit), Wayland socket existed, `sing-box.json` was already absent, process uid was 1000. After
  smoke and the full collection run, `ip netns list` and process checks showed **0 leaked
  namespaces, sing-box, supervisor, or inner runner processes**.

### slim1 setup (single-exit steady vs burst/rest, streaming Carl verification)

Outer coordinator `scratch/browser-cookie-metadata/run_slim_collection.py` (runs on main repo
venv, user space; all journal writes on one coordinator thread):

- Two parallel origin arms on the slim supervisor, both using `pattern_id`
  `mint_litport_mobile_random_us` with versioned `pattern_params`:
  - `steady` (`inter_mint_gap_s` 3.0s, `burst_size` 0) and `burst_rest` (`burst_size` 11,
    `inter_mint_gap_s` 1.5s inside burst, `rest_after_burst_s` 60.0s after each 11 attempts).
  - Inner runner `pw_mint_inner.py` unchanged: one Chrome (natural branded channel, Wayland, no
    proxy flags) per TUN session, fresh isolated `browser.new_context(no_viewport=True)` per
    mint, mouse click into search box + keyboard typing + Enter, home dwell 5s / search dwell
    8s, `max_attempts` 44 per origin session, `no_pass_stop_attempts` 6 (`origin_dud_early_stop`
    when 0 passes after 6 mints), `rolling_fail_window` 12 (`origin_rolling_yield_collapsed`
    when 0 passes in last 12 after at least 2 earlier passes), `max_wall_seconds` 2700.
  - Outer user-space origin retry: `max_origin_retries` 1 (up to 2 origin sessions per arm on
    early stop), `origin_sid` = fresh 12-hex-char Litport `_sid` with `_country-us` and
    `_sttl-86400`, mobile SOCKS5 via TUN on port `5337`. New sticky origin session takes ~16s
    from retry start to `READY` on the slim helper.
- Streaming journal ingest: inner `mints.json` (written atomically per mint) is polled every
  2s by each arm thread; each mint's steps are recorded immediately into the journal under a
  pre-created `jar_collection_session` parent (`batch_journal_id`
  `c8b5b354-cd0f-49a2-9d36-a6e4d8c47605`), with `sameSite` and CDP `partitionKey` metadata
  attached via `record_cookie_attributes` without changing content-hashed `jar_id`.
- Non-wave Carl verification (streamed as jars minted, not after all minting):
  - Max 2 concurrent verifications, at most one new verification dispatched per 4s plus random
    0.3–2.2s start jitter. Each candidate verified with Carl `wreq` (`sameSite` preserved) on a
    **fresh `kilo` HTTP target session (`_sid`) per verification**, 2 queries (mint query and
    a fixed offset query from pool), 5s Q1→Q2 gap. All 48 candidates used **48 distinct
    observed target IPs**.
  - Initial verdict `liked` (2/2 pass) or `suspect` recorded immediately. Each initial `suspect`
    was rechecked once 40–90s (random jitter) later on another fresh `kilo` target with the
    **same 2 query terms**; recheck assessment superseded the initial via `supersedes_id`.
  - Journal `exits` identity note: `ExitRecipe.exit_id()` hashes `key_dict()` which contains
    `group_name`, `network_path`, `gateway_host`, `gateway_port`, and `sticky_username` — **not**
    `session_token`. Earlier `collect_good_jars.py` left `sticky_username` `None` so all origin
    and verify sessions shared few `exit_id`s. This run sets nonsecret labels
    (`litmob_<origin_sid>`, `litkilo_<vsid>`) in `sticky_username` so `exit_id` is unique per
    sticky session.

### slim1 results: origin quality, ~25-search origin collapse, and costs

Litport balance went `6.7686 → 3.4858` during `slim1` (charged **$3.28272** total: **$3.25973**
mobile `mobile-litport` at $5.49/GB for **593.8 MB** and **$0.02299** kilo verification at
$1.19/GB for **19.3 MB** — i.e. Carl search verification on `kilo` cost ~$0.0002 per query).
Mobile traffic averaged **~6.7 MB per mint attempt** (~6.4 MB/mint in `scale1`), giving
**$0.084 mobile spend per final `liked` jar** (39 `liked` jars total: 22 from `steady` arm, 17
from `burst_rest` arm). After subsequent tiny post-checks (including a paired mobile-target
control), balance was **$3.428** — remaining budget is low enough to warrant a top-up decision
before another large mobile collection run. Hard token `allowanceBytes` caps (`620 MB` mobile,
`150 MB` kilo) bounded worst-case spend so the $3.0 floor could not be breached.

Four fresh origin sessions were sampled (2 per arm):

| Origin round | Observed exit IP / ASN | Pacing | Chrome pass | First-window yield and rate | Collapse | Distinct IPs over session |
| --- | --- | --- | --- | --- | --- | --- |
| `steady_r0` | `174.195.193.240` Verizon `AS6167` | steady 3s gap | **0/6** | 0 passes | `origin_dud_early_stop` at 6 | 1 (`174.195.193.240` throughout) |
| `steady_r1` | `107.77.228.187` AT&T `AS20057` | steady 3s gap | **26/39** (66.7%) | **26/27 (96.3%)** in first 18.04 min = **1.44 Chrome pass/min** (median mint 25.6s; one 355.5s outlier mint) | **0/12** after m26 (`origin_rolling_yield_collapsed` at 39) | 1 (`107.77.228.187` over 25.7 min) |
| `burst_rest_r0` | `107.77.213.231` AT&T `AS7018` | bursts of 11, 1.5s gap, 60s rest | **22/37** (59.5%) | **22/25 (88.0%)** in first 14.83 min = **1.48 Chrome pass/min** (median mint 28.7s) | **0/12** after m24 (`origin_rolling_yield_collapsed` at 37) | 1 (`107.77.213.231` over 23.0 min) |
| `burst_rest_r1` | `172.58.254.47` T-Mobile `AS21928` | bursts of 11 | **0/6** | 0 passes | `origin_dud_early_stop` at 6 | 1 (`172.58.254.47` throughout) |

Observations vs hypotheses (kept explicit for later analysis):

- **Observed — carrier draw dominates first-window Chrome yield again:** the two AT&T mobile
  origins passed 48/52 (92.3%) of their first 27 / 25 mints, while the one Verizon and one
  T-Mobile origin passed 0/12 combined (both triggered dud early stop). N=2 good origins and 2
  dud origins is a small draw, not a population rate.
- **Observed — non-roaming origin collapse at ~22–26 searches:** unlike `scale1` (`steady_fast`,
  mean ~28.6s/mint, shorter dwells 3.5s/6.5s, exit IP roamed across 3 AT&T `107.77` subnets
  within 19.4 min and finished **34/37 with last 18 consecutive passes**), in `slim1` sticky
  `_sttl-86400` held **one IP for 23–26 min with zero roaming**, and both good origins flipped
  into 12 consecutive Chrome search failures after ~22–26 passes (~15–18 min, ~1.44–1.48 origin
  Chrome searches/min). In those fails `home_initial` failed but `home_reload_1` still produced
  `home_ok=True` — search specifically rejecting on the origin, not total connectivity loss.
- **Labelled hypothesis (not proven):** collapse tracks a **per-exit-IP search request budget /
  rate window at eBay/Akamai** (rather than per-jar health or session-clock age). Supporting
  contrast: `scale1` spread similar count over ~19 min across 3 exit IPs and never collapsed;
  `slim1` concentrated ~25 searches onto 1 IP for 15–18 min and both hit walls near the same
  count and rate. **Confound:** `steady` and `burst_rest` each have N=1 non-dud origin with
  different origin draws, so pacing vs origin identity is not isolated by this sample. Decisive
  follow-up: (a) hold exit IP fixed and rotate only `_sid` vs hold `_sid` and force IP change;
  (b) compare two concurrent sessions on the same exit IP vs different exit IPs at the same
  combined query rate; (c) replicate non-roaming collapse across >=5 AT&T origins per pacing
  arm with paired interleaved arms.
- **Observed — single-mint multi-minute stall without network death:** one `steady_r1` mint
  (m20) took **355.5s** (vs median 25.6s) while `tun0` still carried ~1 MB up/down per 5s on
  already-established connections and `sing-box` logged no new connections; the loop then
  resumed on its own. Inner `pw_mint_inner.py` checks `max_wall_seconds` only between mints and
  has un-timeout'd awaits (`page.evaluate` in `record()`), so a per-mint `asyncio.wait_for`
  cap and context-close timeout in user space are needed to bound single-mint stalls.

### Carl verification lessons from slim1: wave artifacts vs target-pool false rejects

- **Streaming staggered verification removed wave false-failures:** initial verification passed
  **38/48 (79.2%)** on 48 distinct target IPs, and fresh-target rechecks passed only **1/10**
  of initial `suspect` jars (confirming 9/10 initial `suspect`). Contrast with parallel-wave
  verification of `scale1` jars ~20–40 min after minting, where initial verification passed
  only 14/34 but staggered rechecks raised final `liked` to 30/34. Conclusion: lockstep parallel
  verification created cross-target failure waves; spaced verification on distinct targets has
  high initial `suspect` precision on `kilo` — but `kilo` target choice still produced false
  rejects below.
- **`kilo` verification targets falsely rejected 3 healthy jars (`verify_target_kilo_vs_mobile`):**
  - Three late-window `steady_r1` jars (`m20`, `m22`, `m25`), each `liked` at initial streaming
    verification, later failed `403,403` on **3 distinct fresh `kilo` targets** (`158.46.196.85`
    `AS213541`, `50.126.47.199` `AS5650`, `99.128.35.68` `AS7018`) at 16:07:46–16:08:21 UTC and
    were marked `suspect`.
  - In follow-up **paired same-target controls on Litport mobile targets** (a reference `liked`
    jar `steady_r1 m0` and test jar each run 2 fresh queries on the **same** mobile target
    sticky session, order alternated per pair), **all 3 passed 2/2 while reference also passed
    2/2** (`ref=2/2` on target IPs `174.231.129.163`, `172.59.211.161`, `174.193.192.108`).
    All 3 were restored to `liked` via new `liked` assessments with `supersedes_id`. Their
    `kilo` failures were attributable to those `kilo` target exits, not jar health.
  - Implication: `kilo` is very cheap for Carl searches but is **not** a clean oracle for
    `liked`/`suspect` jar gating. A jar marked `suspect` on one `kilo` target pair is better
    treated as unconfirmed until checked against a passing reference control on the same
    target or on a mobile target pair (`probe_delay_cadence_ab` / paired reference gate).
- **Burning origin IP did not burn tested jars minted on it (`sibling_origin_spillover`):**
  - After `burst_rest_r0` origin had collapsed into 12 straight Chrome search 403s, 3 `liked`
    jars from its late pre-collapse window (`m20`, `m21`, `m24`) still passed **3/3 jobs, 6/6
    queries `200` (60 listings)** in Carl on fresh `kilo` targets (`57.138.33.214`, `73.44.84.122`,
    `76.248.222.111`).
  - For `steady_r1`, 6/6 total tested pre-collapse `liked` jars from both good origins remained
    healthy cross-exit when checked on targets that admitted them (3/3 `kilo` on `burst_r0`,
    3/3 mobile paired on `steady_r1`). Small sample (6 tested of 39 `liked`), and none of those
    jars was pushed to failure on cross-exit targets to measure its own budget — survival only.
- **12h idle longevity — first paired same-target sample (small N=3, carrier confound noted):**
  - Important hygiene lesson: `reverified-liked-jars.json` (30 `scale1` jars) is **not** an
    untouched idle pool — `use1` subsequently used 24 of the 30 and left `suspect` verdicts on
    them via `run_jar_use_patterns_v1`. Six jars remained untouched (only assessors
    `collect_good_jars_v1` and `staggered_reverify_v1`, latest verdict `liked`). Always filter
    candidate controls by assessment lineage (`assessor` + `supersedes_id` chain) in the
    journal before labelling a jar "idle" or "unused".
  - Testing 3 of those 6 untouched jars (~12.2h since mint, zero searches since initial mint
    verification) on **mobile** targets in paired same-target controls: **1/3 stayed `liked`
    (2/2)** and **2/3 failed 0/2** while the reference `liked` jar passed **2/2 on the exact
    same target** (`172.56.241.98`, `166.216.158.86` for the two failures; `107.77.220.50` for
    the one pass).
  - Confound: the single pass was on an **AT&T** mobile target (`107.77`, matching the `scale1`
    AT&T mint origin) and the two paired failures were on **T-Mobile-family** targets
    (`172.56`, `166.216`). So data cannot yet separate 12h age decay from target-carrier match.
    Clean follow-up: test untouched 12h/24h/48h jars with paired reference controls on both
    AT&T-matched and T-Mobile-matched targets (`life_idle_horizon_spotchecks` +
    `life_paired_idle_sibling`). Current `carl_ebay_search` active `liked` count from `slim1`
    is **39** (17 from `burst_rest_r0`, 22 from `steady_r1`), and `slim1` batch + follow-ups are
    recorded in the journal (summary observation `f30ff05f-f901-4c1e-90ba-073e9eaf164e`,
    follow-up observation `e6730c03-cab9-417a-bfff-6b9cb8a55d09`).

## Practical guidance

- Do not judge an exit by its first response alone. First-hit `Error Page` on eBay
  can resolve on a `F5` reload to a 200 home page (and occasionally to Akamai's JS
  interstitial in human-driven Chrome).
- Keep failure shapes distinct when interpreting runs:
  - Static `Error Page` once: often flips to 200 home on reload in both Chrome
    and Carl — home flip alone does not predict search pass.
  - `Pardon Our Interruption...` ("Checking your browser"): JS interstitial —
    rarely seen in automated runs (0 in journal across automated batches);
    human-driven Chrome passed after it on one mobile exit.
  - Proxy `HTTP transport failed before a complete body was received`: Decodo
    tunnel/peer drop, **not** an eBay HTTP 403 — exclude from eBay 403 rates
    (and note Carl's `ManagedDecodoWreqSession` disables a session after a
    transport `AcquisitionFailure`).
- Randomize gateway ports across `11000–19000` for fresh sticky token draws and
  record token + port + duration + observed exit IP for every session. Pin both
  token and port when revisiting the same sticky exit from Chrome and Carl.
- Cookie handoff to Carl is cross-exit capable, not limited to the origin
  sticky token — but screen jars with a **2-query Carl check** (5s gap), not a
  single query or Chrome search status alone, before counting a jar as good.
- Never run uinput automation on a locked screen; never send marketplace traffic
  from the home IP (use the isolated netns or Carl proxy sessions); never print
  cookie values or proxy passwords in chat, logs, or docs.
- Avoid repository-wide formatters/checks while parallel uncommitted work is in
  the working tree; scope `ruff` / `basedpyright` / `pytest` to specific files
  (for the journal: the 4 journal source/test files, 8 tests passing via
  `uv run pytest src/carl/_tests/test_experiment_journal.py -q`).
- For production search reliability without Akamai HTML friction, eBay's official
  Browse API is the sanctioned lane (`api.ebay.com/buy/browse/v1/item_summary/search`,
  developer approval and daily call quota apply).

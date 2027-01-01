# Marketplace search session and anti-bot reference evidence

## Scope and rules of the experiments

This document preserves dated protocol and anti-bot observations from live
experiments run on 2026-12-27 and 2026-12-28. It is historical evidence, not a
setup recipe or a current guarantee that any route or peer will succeed. For
current configuration see [setup and everyday usage](setup-and-usage.md); for
Facebook request structure see
[Facebook search reference evidence](facebook-search-reference.md). For a
concise map of session strategies (including later human-driven natural Chrome
over transparent namespace routing) see
[marketplace session approaches](marketplace-session-approaches.md).

All live marketplace traffic in these experiments used the Decodo mobile route
`["decodo", "personal", "carl"]` (`gate.decodo.com`). No marketplace request was
sent from the operator's home IP. All search requests below were run without
database writes.

No cookie values, proxy passwords, or response-negotiated secrets are reproduced
here. Cookie values were present in local capture files on disk and were used in
memory for the handoff tests, but they are not part of the evidence files listed
in the final table.

## Local experiment code (working tree, uncommitted)

At the time of writing these files are present locally; some are untracked or
under `scratch/` (which is excluded locally in `.git/info/exclude`):

- `src/carl/io/direct_search.py` and `carl direct-search` in `src/carl/cli.py`:
  single-shot cookie-seeded searches for `ebay`, `facebook`, `amazon`, and
  `reverb`. Default network route is `carl` (Decodo mobile). Cookie loader accepts
  either a capture object with a `cookies` array or a bare array and requires a
  `value` field on every cookie. Facebook defaults to location identifier
  `103966822975104` and radius 40 miles.
- `src/carl/_tests/test_direct_search.py`: unit tests for the cookie loader,
  metadata-only rejection, httpx jar seeding, and the Amazon result parser.
- `scratch/browser-cookie-metadata/reader.py` and `worker.js`: disposable Chrome
  profile preparation, unpacked extension generation, and cookie export with
  values over native messaging.
- `scratch/browser-cookie-metadata/run_site_batch.py` and `search-terms.json`:
  parallel four-site batch runner (50 terms per site, 5-second inter-search gaps).
- `mise.toml`: `conda:xorg-xvfb-server` `21.1.26`, locked for `linux-x64` only
  because that package has no macOS build. `mise.lock` updated accordingly.

Amazon and Reverb support in `direct_search.py` is experimental test-only code.
Carl's production source adapters remain eBay and Facebook Marketplace.

## Four-site batch experiment

Protocol:

- 50 site-specific terms per site from `search-terms.json` (musical instruments
  and gear for Reverb; mixed consumer terms for Amazon, eBay, and Facebook).
- One fresh disposable Chrome profile per site, extension loaded via
  `chrome://extensions` Load unpacked under Xvfb with `xdotool`, then regular
  Chrome 159 running with remote debugging disabled (no CDP used for site visits).
- The browser loaded only the site's homepage before cookies were read. Searches
  themselves were issued by Carl from Python, not by the browser.
- Four sites ran in parallel. Each site used one Decodo sticky session pinned to
  gateway port `11000` and `sessionduration-30` (Carl settings also set
  `session_duration_minutes=30` so Chrome and Carl shared the same upstream
  session). Chrome reached Decodo through a local loopback authentication relay
  bound to that exact token, port, and duration.
- Minimum gap between the end of one search call and the start of the next was
  5 seconds per site (`min_gap_seconds` = `5.0` for all four sites).
- Results were consolidated from local run directories
  `2026-12-28T03-16-10-791Z` (eBay and Facebook) and `2026-12-28T03-19-13-634Z`
  (Amazon and Reverb) into `combined-4sites/`.

| Site | Searches with usable results | HTTP statuses | Classifications | Listings per result | Mean call duration |
| --- | --- | --- | --- | --- | --- |
| Amazon | 50 / 50 | 200 (50) | `usable_results` (50) | min 22, median 60, max 60 | 1.411 s |
| Reverb | 50 / 50 | 200 (50) | `usable_results` (50) | 20 on every page | 0.772 s |
| Facebook | 49 / 50 | 200 (50) | `search_results` (49), `bot_challenge` (1) | median 15 on successes | 1.560 s |
| eBay | 0 / 50 | 403 (50) | `error_page` (50) | 0 | 0.309 s |

Additional per-site details:

- Amazon search responses are server-rendered HTML; result cards were extracted
  with an `HTMLParser` matching `data-component-type="s-search-result"`.
- Reverb's `/marketplace` HTML page is a client-rendered shell without listings.
  Searches therefore called `https://api.reverb.com/api/listings` with query,
  `per_page=20`, `Accept: application/hal+json`, and `Accept-Version: 3.0`.
  Reverb always returned 20 listings per page for the tested terms; a single
  binocular search in an earlier check returned `total: 1`, which matched the
  API's reported total rather than a parser drop.
- Facebook used the `/marketplace/` bootstrap to extract session material, then
  posted the GraphQL route-definition search request through Carl's httpx-based
  `ManagedDecodoSession`. One early term (`king bed frame`, third query) returned
  HTTP 200 with a `bot_challenge` classification; the other 49 returned search
  results. End-of-run cookie count exported from the session was 4.
- eBay failed all 50 calls with the static Akamai error page even though the
  session cookie jar grew from 3 cookies after the homepage to 50 cookies by the
  end of the 50 error responses. Receiving and sending cookies on 403 responses
  did not improve standing on that peer.
- Whether Amazon or Reverb required the Chrome-captured cookies at all (versus a
  fresh anonymous Carl session on a comparable Decodo peer) was not isolated in
  this batch.

## Decodo mobile sticky-session behavior (verified)

- A sticky session is selected by proxy username of the form
  `<mobile-user>-country-us-session-<20-char alphanumeric token>-sessionduration-<minutes>`
  on `gate.decodo.com`. Carl's default configured duration is 10 minutes; Carl's
  `select_decodo_session_settings` already chooses one endpoint port for the
  lifetime of a provider session.
- Reusing the same username and the same gateway port across separate processes
  and clients returns the same exit IP. In a 20-connection concurrent relay stress
  check through one local relay, 20 of 20 requests succeeded and all reported one
  exit IP (`172.56.117.204`).
- Browser and Carl can share one sticky session without giving Chrome the Decodo
  password or letting Chrome pick a different gateway port: run a loopback HTTP
  relay on `127.0.0.1` that adds upstream `Proxy-Authorization` for the exact
  sticky username, password, and pinned gateway port, and point Chrome's
  `--proxy-server` at that loopback relay.
- Gateway port number itself did not determine eBay pass rate. For a single batch
  of 12 fresh tokens each, search returned 200 on 6/12 random ports (from Carl's
  configured 11000-19000 range), 3/12 on fixed port 11000, and 2/12 across fixed
  ports 12345/15000/17000. Pass rate tracked the assigned upstream peer rather than
  whether port 11000 specifically was used.
- Sharing a sticky token (and a verified identical exit IP at probe time) did not
  guarantee identical outcomes across separate client connections. In both
  `clean-ab-rounds.json` rounds, a pre-screen search on a fresh token returned 200
  with 60 listings immediately before the timed run, yet Carl's session at t=0
  received 403 on the same exit IP reported by `api.ipify.org` for every client.
  Possible causes (multiple upstream egress nodes behind one shared NAT IP, or
  per-connection Akamai state) were not distinguished.

## eBay response forms and where listings live

- When a search URL (`https://www.ebay.com/sch/i.html?_nkw=...`) returns HTTP 200,
  the listing results are present in the initial server-rendered HTML. Carl
  extracted 60 listings per page with no JavaScript execution. Results are not
  loaded only by later JavaScript XHRs.
- Two distinct failure pages appeared:
  - Static Akamai `Error Page | eBay`: HTTP 403, body about 1.89 kB (1892-1893
    bytes in sampled responses), `server: AkamaiGHost`, text `SORRY Something went
    wrong on our end` with a reference ID shaped like
    `0.<hex>.<timestamp>.<id>`. This page does not auto-reload. Regular Chrome 159
    stayed on `Error Page | eBay` across 15/15 re-navigations from t=7.0 s to
    t=110.5 s in the saved retry timelines. In `c154-clear-summary.json`
    Chrome 154 also stayed on `Error Page | eBay` for 116 seconds of 4-second
    re-navigation checks.
  - Akamai JavaScript interstitial `Pardon Our Interruption...`: when Chrome 154
    encountered this instead of the static error page, its JS challenge sometimes
    completed. In `clean-ab-rounds.json` both rounds went from `Error Page` at
    t=8.0 s and t=17.4 s to `Pardon Our Interruption...` at t=26.8 s to
    `Binoculars for sale | eBay` at t=36.2 s while re-navigating roughly every
    9 seconds.
- Homepage access and search access are gated separately. On paired token 4
  (`72.76.210.175`), Chrome 159 loaded the real homepage while both Chrome 159 and
  Carl received `Error Page` on searches. Carl's homepage GET also flipped from
  403 to 200 when given Chrome 159's exact header values, while Carl's search GET
  remained 403 on that same token.

## Cookie observations and Chrome-to-Carl cookie handoff

Homepage-only capture on a working eBay peer produced 3 Chrome cookies:

| Cookie | Domain | Flags observed | Approximate value length |
| --- | --- | --- | --- |
| `bm_so` | `.ebay.com` | Secure | 547 |
| `bm_lso` | `.www.ebay.com` | not Secure | 561 |
| `bm_s` | `.ebay.com` | HttpOnly, Secure | 1068 |

By contrast, an anonymous Carl homepage GET that returned 403 had only 2 cookies
in its jar (`bm_s` at 948 characters and `bm_so` at 547 characters).

On one peer/session (same sticky token, after Chrome loaded the homepage):

- Carl homepage GET with no cookies returned 403 (1892-byte error page), with
  either Carl's Chrome 154 profile headers or Chrome 159's exact headers.
- Carl homepage GET seeded with Chrome's 3 homepage cookies returned 200 (~404-405
  kB real homepage HTML, title `Electronics, Cars, Fashion, Collectibles & More | eBay`)
  with both header sets, and accumulated a fuller jar (`__uzma` through `__uzme`,
  `__uzmf`, `dp1`, `ds2`, `ebay`, `nonsession`, `s`, plus the original cookies).
- Despite that 200 homepage, subsequent Carl search GETs with those cookies still
  returned 403 `error_page`: 10/10 queries in one run, and 0/12 plus 0/12 in direct
  search vs home-then-search comparisons on 12 tokens. Overriding `ebay_search_plan`
  with exact Chrome 159 header values also left search at 403 on those peers.

Cookie handoff worked once the browser itself had reached real search result
pages on the same sticky session:

- Chrome for Testing 154 loaded `https://www.ebay.com/sch/i.html?_nkw=binoculars`
  by URL on a token found on prescreen attempt 10. Its title progressed from the
  raw URL (`ebay.com/sch/i.html?...`) at t=6.5 s to `Binoculars for sale | eBay` at
  t=13.4 s. Five further browser searches by URL all returned real result pages.
- The browser's jar at that point held 52 cookies. Exporting those cookies (with
  values) and seeding them into a fresh Carl `ManagedDecodoWreqAcquirer` `wreq`
  session on the same sticky token and port 11000 yielded 5/5 HTTP 200
  `usable_results` responses with 60 listings each (3-second sleeps in this
  particular script; `chrome154-handoff-summary.json`).
- By contrast, cookies captured from a homepage-only visit or from `Error Page`
  (3 to 6 cookies) never unlocked Carl search.

Interpretation: the transferable state for eBay search appears to be tied to
having actually passed the search/challenge gate on that network peer, not merely
holding `bm_s`/`bm_so` from an anonymous or challenged homepage load.

## TLS, HTTP/2, and header fingerprint comparisons

Fingerprint echo measurements were taken through Decodo from the same client
exit IP (`71.253.190.54`, different source ports):

| Client | JA4 | JA3 hash | Peet hash | HTTP/2 Akamai hash |
| --- | --- | --- | --- | --- |
| `wreq` `Profile.Chrome154` (Linux) | `t13d1517h2_8daaf6152771_cb7bf5808d99` | `537cebb7188dcc10a4a48ce745c9cd2b` | `fc97c1cdfb1409c9a9326c1b726d1dee` | `52d84b11737d980aef856699f885ca86` |
| Real Chrome for Testing 154 | `t13d1518h2_8daaf6152771_4980c97edce0` | `89c065507ed540f11a1e773562a59954` | `493a80d6a4267c7820685d29d92aa946` | `52d84b11737d980aef856699f885ca86` |
| Real Chrome 159 | `t13d1517h2_8daaf6152771_cb7bf5808d99` | `638a7270be22baaca5395eda600ae791` | `fc97c1cdfb1409c9a9326c1b726d1dee` | `52d84b11737d980aef856699f885ca86` |

`wreq` on `Profile.Chrome154` already matched real Chrome 159's JA4, Peet hash, and
Akamai HTTP/2 hash. Only JA3 differed. TLS/H2 fingerprint mismatch therefore does
not explain Carl's 403s on peers where real browsers or `wreq` also failed.

Header comparison on a local echo server (`local-headers.json`):

- `wreq` `Profile.Chrome154` sent 15 headers including `Chrome/154.0.0.0` UA,
  `sec-ch-ua: "Chromium";v="154", "Google Chrome";v="154", "Not A(Brand";v="99"`,
  `accept` without `image/jxl`, `priority: u=0, i`, and (with Carl's plan)
  `referer: https://www.ebay.com/` and `sec-fetch-site: same-origin`.
- Real Chrome 159 sent 13 headers with `Chrome/159.0.0.0` UA,
  `sec-ch-ua: "Google Chrome";v="159", "Not/A)Brand";v="8", "Chromium";v="159"`,
  `accept` including `image/jxl`, and `sec-fetch-site: none` on a cold navigation.
  It did not send `sec-ch-ua-full-version`, `sec-ch-ua-platform-version`, or
  `sec-ch-ua-model` unprompted.
- Carl's `EBAY_NAVIGATION_HEADER_ORDER` in `src/carl/core/ebay.py` lists 18 header
  names, and `src/carl/io/wreq.py` `_ClientHints` negotiates `sec-ch-ua-model` and
  `sec-ch-ua-platform-version` as `""` when `Accept-CH` requests them (it never
  fabricates `sec-ch-ua-full-version`). The test-only
  `_chrome_navigation_headers()` in `direct_search.py` used a slightly different
  grease brand (`"Not(A:Brand";v="8"`) and omitted `image/jxl` from `Accept`.
- Matching Chrome 159's exact header values on Carl's search plan did not unlock
  search 403s on bad or marginal peers. Header tweaks alone are not the lever.

## Browser version and launch-mode observations

A surprising divergence remains unexplained at the root-cause level: on the exact
same exit IP and sticky token, Chrome 154 CfT and `wreq` could pass eBay search
while regular branded Chrome 159 received `Error Page | eBay`:

- In `chrome-on-good-results.json`, three tokens were pre-screened by Carl `wreq`
  to `home=200`, `search=200` (60 listings). Regular Chrome 159 got `Error Page` on
  all three searches on all three tokens. Chrome 154 CfT on the same tokens got
  3/3 real search pages on the first token (exit IP `162.83.223.148`, the same IP
  on which Chrome 159 got `Error Page`) and `Error Page` on the other two.
- In `same-ip-summary.json`, Carl `wreq` pre-screen passed (`home=200`,
  `search=200` 60 listings) on token `WQo8U5IpcOrwKwCMxQ6s` and Chrome 154 loaded
  the homepage plus two search pages, all on exit IP `172.59.182.64`; Chrome 159 on
  that same IP got `Error Page` on all three.
- In other runs, Chrome 159 failed 15/15 search URL navigations from t=7.0 s to
  t=110.5 s on tokens that had passed a Carl search pre-screen (all `Error Page`),
  across 4 runs (1 initial run and 3 retry runs, each retry pre-screening a fresh
  token that passed Carl search, including one found on prescreen attempt 19),
  never reaching a cleared cookie jar.
- In `clean-ab-rounds.json`, Chrome 154 cleared via `Pardon Our Interruption...`
  to real results by t=36.2 s on 2/2 tokens while Chrome 159 returned to or stayed
  on `Error Page` through t=36.2 s.

Not isolated: whether the Chrome 154 advantage comes from Chrome 154 versus 159
client-hints/protocol details, Chrome for Testing versus branded Google Chrome
build flags/branding, running CfT with `--no-sandbox`, or random peer variance.
Do not treat browser launch alone as a reliable eBay unlock without pre-screening
the specific browser and peer combination being used.

## Chrome, extension loading, and Xvfb operational notes (no CDP)

- Regular branded Chrome 159 ignored `--load-extension` (and
  `--enable-automation` did not change that). Loading the extension through
  `chrome://extensions` (Developer mode, then Load unpacked) worked and the native
  messaging host connected.
- For regular Chrome 159 on a private Xvfb display, reliable operation required
  launching under `dbus-run-session` with `--password-store=basic`. Without
  `basic`, Chrome's cookie service hung waiting on KWallet on the private D-Bus
  session bus and `chrome.cookies.getAll` (used by the reader extension) timed
  out. Helpful flags/env for X11 window automation: `--ozone-platform=x11`,
  `GTK_USE_PORTAL=0`, `QT_QPA_PLATFORM=xcb`, `DISPLAY` set to the Xvfb display,
  `WAYLAND_DISPLAY` unset.
- `xdotool` observations on a 1600x1000 Xvfb window at position (0,0):
  - Send `xdotool type <url>` and `xdotool key Return` as separate invocations;
    chaining them in one command caused `type` to consume the trailing Return.
  - On `chrome://extensions` with default layout, Developer mode toggle was around
    (1573, 115), Load unpacked button around (85, 171), file-dialog location entry
    around (800, 689) (after Ctrl+A), and dialog Open/OK around (1062, 729).
  - To find Chrome's window without depending on WM_CLASS (which differs for
    Chrome for Testing), list `xwininfo -root -children` and pick the window with
    width at least 1000 px.
  - `xdotool getwindowname <wid>` gives a useful page-state signal on eBay
    (`Error Page | eBay`, `Pardon Our Interruption...`, `<Query> for sale | eBay`,
    or the raw URL while still loading). Plain-text pages such as `api.ipify.org`
    can be read without CDP by sending Ctrl+A, Ctrl+C and reading `xsel -b -o`.
- Chrome for Testing `154.0.8037.92` was downloaded from Google's Chrome for
  Testing distribution and unpacked to `/tmp/chrome154/chrome-linux64/chrome`
  (left on disk along with the ~500 MB zip). Two operational requirements:
  - `--load-extension=<path>` works directly on this build (native messaging
    host connected immediately without clicking through `chrome://extensions`).
  - `--no-sandbox` is required because the extracted archive's `chrome_sandbox`
    lacks the setuid bit; otherwise the zygote aborts with a FATAL sandbox error.
- Each site visit in the batch ran with remote debugging disabled. Setup used
  Xvfb + `xdotool` clicks, not CDP. (Earlier setup experiments before this
  convention had tried CDP, but the reported results above come from non-CDP runs.)

## `wreq` custom profile support (wreq 0.13.1)

- `wreq.emulation.Emulation(profile=..., platform=..., http2=True, headers=True)`
  accepts only a `Profile` enum preset and a `Platform` enum value (`Linux`,
  `Windows`, `MacOS`, `Android`, `IOS`). There is no Chrome 159 preset in wreq
  0.13.1; the newest Chrome presets are `Profile.Chrome153` and
  `Profile.Chrome154`. `Emulation` `http2=False` only skips the profile's HTTP/2
  settings (its docstring states explicitly that False does not disable HTTP/2).
- A custom fingerprint can be assembled on `wreq.Client(...)` using keyword
  options: `tls_options=TlsOptions(...)` (defined in `wreq/tls.py`),
  `http2_options=Http2Options(...)` (defined in `wreq/http2.py`), and custom
  `headers=...`, combined with
  `Emulation(profile=Profile.Chrome154, platform=Platform.Linux, http2=False, headers=False)`
  so the preset's H2 and header defaults do not override them. In `wreq/tls.py`
  the `AlpnProtocol` members are `HTTP1`, `HTTP2`, and `HTTP3` (there is no
  `HTTP11` member). Constructing a client with `tls_options`, `http2_options`, and
  a custom User-Agent was verified working against a local server.
- Carl's transport wrapper in `src/carl/io/wreq.py` currently exposes
  `emulation_profile` as `Literal["Chrome153", "Chrome154"]` plus platform
  selection; it does not yet pass through custom `tls_options` or `http2_options`.
- Given the fingerprint results above, building a Chrome 159 TLS/H2 profile is
  unlikely by itself to improve eBay search pass rates: `Profile.Chrome154` already
  matched Chrome 159's JA4, Peet, and HTTP/2 hashes.

## Practical implications (proposals, not yet implemented)

- Do not run a 50-query batch on one unverified sticky token. The current
  `run_site_batch.py` keeps one token for all 50 queries even when every response
  is 403, which is why eBay produced a clean 0/50 on a bad peer.
- A more promising eBay flow to try next:
  1. Generate a fresh 20-character sticky token on one pinned gateway port and
     duration, and send a single Carl `wreq` search GET through that token.
  2. On 403, abandon that token and try another (with a small backoff and a bounded
     attempt budget plus recorded `attempts_to_pass`). Observed initial pass rates
     varied widely with pool conditions over the evening: 4/12 (33%) in two
     separate 12-token samples (`peer-sample.json` and an earlier parallel probe,
     both `home=200`/`search=200` on 4 tokens), ~6/12 on random ports in another,
     dropping to 0/25
     (`pure-carl-durability.json`) and 2/12 in later probes. Pool yield is time
     varying and cannot be assumed to stay near one quarter or one third.
  3. Once a search returns 200 with usable listings, keep that same open Carl
     session (same token, pinned port, duration, and cookie jar) and run the 50
     queries at 5-second end-to-start gaps. On a token found after 29 attempts,
     11/11 consecutive searches (including the initial one) returned HTTP 200
     with 60 listings each (`one-session-durability.json`). Longer runs on one
     token remain unverified.
  4. Write a `session-<site>.json` manifest for every site (token, gateway port,
     duration, exit IP, prescreen attempts, and browser capture metadata). In the
     first batch runs, session manifests were written only for Amazon and Reverb
     because the other two runs were started from an earlier script version.
- If browser-cleared cookies are desired for eBay parity, pre-screen tokens before
  launching Chrome, and verify the browser actually reached `<Query> for sale` (not
  merely a 200 homepage) before exporting cookies. Chrome 154 CfT cleared
  challenges more often than regular Chrome 159 in these tests, and its cleared
  cookies transferred to Carl `wreq` (5/5 HTTP 200).

## Evidence files (local, untracked)

These files contain the summarized raw results and no cookie values. They live in
`scratch/browser-cookie-metadata/search-runs/` on the machine where the
experiments ran. Byte counts and SHA-256 hashes are recorded so later analysis can
confirm it is reading the same artifacts.

Batch summary (`combined-4sites/`):

| File | Bytes | SHA-256 |
| --- | ---: | --- |
| `summary.json` | 1315 | `e6fc810d6df467dd4953287ba9680d0a041de9b8c73ca98353955f182c1572f3` |
| `ebay.json` | 21802 | `c061f0fa8ce06db7a528337ad0b0001660c08020f3ae8321ca537150bb6334ed` |
| `amazon.json` | 83417 | `ff5edae2532d37f62fb01f509e05fa15b775d5c0256b6a3ef0653e0cc5a811b4` |
| `facebook.json` | 28774 | `63a3ed28881aa429044b13130f70ac7ccb5be4d309fc664b3a1582514947ab69` |
| `reverb.json` | 93022 | `66e54045e7df437f1e4a6130327b21ec3dfa29b9025a809608b19c772940ba12` |

eBay targeted exploration (`ebay-exploration-findings/`):

| File | Bytes | SHA-256 |
| --- | ---: | --- |
| `c154-clear-summary.json` | 2908 | `1ee210fb0a9a8584394ca16056388f9211eb3e9fe347c586b9419fc7c95d6375` |
| `chrome-on-good-results.json` | 1845 | `2cb40eb4de0ec54b582a8f2bb00cfdf04b3630fde5d5ccb362bb30bca34d15fa` |
| `chrome154-handoff-summary.json` | 1801 | `435895712e2023e3759f647952843b329ed63ecf7972d56bc6a2db30e892265c` |
| `clean-ab-rounds.json` | 3302 | `556be54f5b0856d48675f47e3e0cc35846629c75f047c55e315b1283056028a2` |
| `local-headers.json` | 2149 | `80c729191e63097e6d2953b35fc4a62c17c77290070f49d2d050f817f2b4d80d` |
| `one-session-durability.json` | 1406 | `612db18bc9c6fa16b258cf065c94c5b1ead2cbb80faed7c677168008d35cb844` |
| `paired-results.json` | 1879 | `db7d61e6a6b3e85ad3e80e50bb73c633dd7e865af46a2462a1bcb6b9dce2092b` |
| `peer-sample.json` | 1822 | `60f500ab288e4c985e4bdc7b3d04fa6ac6a8997ac2f4b6e9ee45fa1482c84516` |
| `pure-carl-durability.json` | 138 | `f7dc7e8f6edaa1fa496ec3b2594c6251bf3c02780b3963be7970b308b8f4a2b8` |
| `same-ip-summary.json` | 1232 | `60f61741ad4c14b0f960c134ca68f4687c1cf088ff397c87886707f621aeece4` |
| `tls-fingerprints.json` | 812 | `904ced88715089156cdc3a1fe286fa6a8dde6d5de83ad082e32276f425a2c535` |

One raw export of the 52 cleared Chrome 154 cookies from the handoff test remains
outside the repository at `/tmp/ebay-explore/cleared-cookies.json` (20243 bytes).
It contains live cookie values and is intentionally not linked into tracked
documentation or copied into the repository. `/tmp` contents do not survive a
host reboot.

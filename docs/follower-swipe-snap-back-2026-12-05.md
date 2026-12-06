# A swipe that snaps back on a follower (2026-12-05)

Historical probe, not maintained. Line numbers are from main d115365 (web 483, binary 482)

## What was reported

Right after song 373 went out over the air, a swipe to 373 snapped back to the page before. Opening 373 by number worked

## What it is

The follow feature, not song 373. It happens on any page

On signovivo.com, while a director is live:

- A swipe or an arrow key that leaves the director's page counts as a stray move. The 4 second relay heartbeat sees the page differs from the director's, forces a poll and renders the director's page again, up to 3 tries (`web/src/app.js`, the F1 block, about line 4214)
- A number jump off the director's page pauses following and shows "Volver a en vivo" (`goToDraftSong`, about line 1988). Only the number pad does this

In the native app:

- The web relay code does not run (`startRelayFollow`, about line 4298)
- A follower gets the director's page again every second and renders it (`PdfReaderApp.tsx`, `case "page"`, about line 2548), so a swipe and a number jump are both pulled back
- Nothing sends a page back to a director, so nothing undoes a director's swipe

## What was measured

On the live site, web 483, desktop browser, 2026-12-05 about 6:30 PM CT:

| Case | Result |
| --- | --- |
| Fake director on 372, swipe to 373 | on 373 at 0.1 s, back on 372 at 0.4 s after 1 forced poll |
| Fake director on 372, number jump to 373 | still on 373 after 13 s, "Volver a en vivo" shown |
| No director live, swipe from 372 to 373 | still on 373 after 13 s |

Not measured: the native app. The native lines above come from reading the code

Not known: which device the report came from

## Next time

If a page won't stick on a device, first ask whether that device was following a live director

## The probe

Paste into the browser console on signovivo.com. It fakes a live director inside that one tab: it answers the relay's `/state` request and replaces the WebSocket. It publishes nothing, so no other device sees it. Reload the tab to remove it

```js
// 1. Fake a live director on page 372 (this tab only)
(() => {
  const F = (window.__svFake = { page: 372, seq: Date.now() + 5000000, pushes: 0, polls: 0 });
  const snap = (withNow) => {
    const t = Math.floor(Date.now() / 1000);
    const s = { v: 1, page: F.page, totalPages: 373, mode: "standard", bookId: "standard", seq: F.seq, ts: t };
    if (withNow) s.now = t;
    return s;
  };
  const realFetch = window.fetch.bind(window);
  window.fetch = (input, init) => {
    const url = typeof input === "string" ? input : (input && input.url) || "";
    if (/signovivo-sync[^/]*\/r\/[^/]+\/state/.test(url)) {
      F.polls++;
      return Promise.resolve(
        new Response(JSON.stringify(snap(true)), { status: 200, headers: { "content-type": "application/json" } }),
      );
    }
    return realFetch(input, init);
  };
  const RealWS = window.WebSocket;
  class FakeWS extends EventTarget {
    constructor(url) {
      super();
      this.url = url;
      this.readyState = 0;
      setTimeout(() => {
        this.readyState = 1;
        this.dispatchEvent(new Event("open"));
        this._push();
      }, 60);
    }
    send(d) {
      if (d === "ping") setTimeout(() => this._push(), 30);
    }
    _push() {
      if (this.readyState !== 1) return;
      F.pushes++;
      this.dispatchEvent(new MessageEvent("message", { data: JSON.stringify(snap(false)) }));
    }
    close() {
      if (this.readyState === 3) return;
      this.readyState = 3;
      this.dispatchEvent(new CloseEvent("close"));
    }
  }
  FakeWS.CONNECTING = 0;
  FakeWS.OPEN = 1;
  FakeWS.CLOSING = 2;
  FakeWS.CLOSED = 3;
  window.WebSocket = FakeWS;
  // The real socket closes on its next ping. The app reconnects and gets the fake one
  RealWS.prototype.send = function () {
    try {
      this.close();
    } catch (e) {}
  };
})();
// Wait about 9 s. The page follows the fake director to 372
```

```js
// 2. Swipe left (next page) and log every page change for 11 s
(() => {
  const el = document.getElementById("viewer-shell");
  const img = document.getElementById("page-image");
  const T = (window.__svTrace = { t0: Date.now(), events: [], last: null });
  const sample = () => {
    const p = img.dataset.page;
    if (p !== T.last) {
      T.events.push({ ms: Date.now() - T.t0, page: p });
      T.last = p;
    }
  };
  sample();
  const timer = setInterval(sample, 100);
  setTimeout(() => clearInterval(timer), 11500);
  const touch = (x, y) => new Touch({ identifier: 1, target: el, clientX: x, clientY: y });
  el.dispatchEvent(
    new TouchEvent("touchstart", {
      bubbles: true,
      cancelable: true,
      touches: [touch(300, 400)],
      targetTouches: [touch(300, 400)],
      changedTouches: [touch(300, 400)],
    }),
  );
  el.dispatchEvent(
    new TouchEvent("touchend", {
      bubbles: true,
      cancelable: true,
      touches: [],
      targetTouches: [],
      changedTouches: [touch(100, 400)],
    }),
  );
})();
// Later: window.__svTrace.events
```

```js
// 3. Number jump to 373
document.getElementById("song-jump-trigger").click();
for (const k of ["3", "7", "3", "Enter"]) {
  window.dispatchEvent(new KeyboardEvent("keydown", { key: k, bubbles: true, cancelable: true }));
}
```

For the case with no director: reload the tab, jump to 372 by number, then run step 2

# A swipe to 373 that snapped back (2026-12-05)

Historical probe, not maintained. Line numbers are from main d115365 (web 483, binary 482)

## Correction, 2026-12-07

The first version of this file said the cause was the follow feature. That was WRONG for this report. Miguel said on 2026-12-07 it happened on the director's device, and nothing pulls a director's page back. The follower measurements further down are still true. They don't explain the report

## What was reported

2026-12-05, from the director's device (the native app), minutes after song 373 was armed for the fleet at 4:58 PM CT:

- 5:07 PM CT: "it doesnt seem to allow navigation to 373 it snaps bavk to 372 or whatever came before"
- 5:18 PM CT: "nevermind i think it only happens on swipe not direct number navigation"

## Where it stands

Not proven. The best fit: the device still had the 372-song book at 5:07 PM, and the update installed itself between the two messages

What supports it:

- On a book with N songs, a number past N lands on the last page with no message, and a swipe past the last page does nothing (`resolveSongPage`, about line 1073, and `turnPage`, about line 2779, in `web/src/app.js`). Measured on the live 373-song book: 374 and 999, typed from song 100, both landed on 373, and a swipe left on 373 stayed on 373. On the 372-song book the same code puts "373" on 372
- A downloaded book installs itself by reloading the WebView, with no prompt and no wait (`canApplyNow` in `src/bookUpdate.js`, `performApplySwap` in `PdfReaderApp.tsx`, about line 2252). Read in the code
- The relay showed the director device on the 373-song book at 5:12 PM CT (`totalPages: 373`). There is no snapshot from 5:07 PM, so the book it had then is not known

What it does not explain: a swipe that snaps back once the 373-song book is in. No cause was found for that:

- A swipe from 372 to 373 and a number jump to 373 send the shell the same message: `page-changed`, page 373, totalPages 373. Measured on the live bundle with a fake shell in one browser tab
- The shell treats that message the same way for both. A director never gets a page sent back to its own screen, except its own page again after a WebView reload (`PdfReaderApp.tsx`: `case "page-changed"`, about line 1447, `case "bridge-ready"`, about line 1388, `case "page"`, about line 2548). Read in the code, not run on a device

Open: on the director's device, with "373 cantos" on the build badge, does a swipe from 372 to 373 stay? If it does, this is closed. If it snaps back, the next step is that device's own diagnostics log

## Next time

If a page won't stick on a device, ask two things first:

- What the build badge says. Its last part is the song count of the book on that device ("372 cantos" or "373 cantos")
- Whether that device was following a live director

## What a follower does (not the cause here)

On signovivo.com, while a director is live:

- A swipe or an arrow key that leaves the director's page counts as a stray move. The 4 second relay heartbeat sees the page differs from the director's, forces a poll and renders the director's page again, up to 3 tries (`web/src/app.js`, the F1 block, about line 4214)
- A number jump off the director's page pauses following and shows "Volver a en vivo" (`goToDraftSong`, about line 1988). Only the number pad does this

In the native app:

- The web relay code does not run (`startRelayFollow`, about line 4298)
- A follower gets the director's page again on every director heartbeat (every 100 ms, `startDirectorHeartbeat`, about line 944) and renders it (`PdfReaderApp.tsx`, `case "page"`, about line 2548), so a swipe and a number jump are both pulled back
- Nothing sends a page back to a director, so nothing undoes a director's swipe

Measured on the live site, web 483, desktop browser, 2026-12-05 about 6:30 PM CT:

| Case | Result |
| --- | --- |
| Fake director on 372, swipe to 373 | on 373 at 0.1 s, back on 372 at 0.4 s after 1 forced poll |
| Fake director on 372, number jump to 373 | still on 373 after 13 s, "Volver a en vivo" shown |
| No director live, swipe from 372 to 373 | still on 373 after 13 s |

Not measured: the native app. The native lines above come from reading the code

## The probe

Paste into the browser console on signovivo.com. Nothing here publishes anything, so no other device sees it. Reload the tab to remove it

Steps 1 to 3 are the follower case. Step 1 fakes a live director inside that one tab: it answers the relay's `/state` request and replaces the WebSocket. Steps 4 and 5 are the director case, run in a fresh tab with no director live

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

```js
// 4. A number past the last song, typed from song 100. Run 2026-12-07 on the 373-song book:
//    { from: "100", after374: "373" }
(async () => {
  const img = document.getElementById("page-image");
  const jump = async (digits) => {
    document.getElementById("song-jump-trigger").click();
    for (const k of [...digits, "Enter"]) {
      window.dispatchEvent(new KeyboardEvent("keydown", { key: k, bubbles: true, cancelable: true }));
    }
    await new Promise((r) => setTimeout(r, 2500));
    return img.dataset.page;
  };
  const from = await jump(["1", "0", "0"]);
  const after374 = await jump(["3", "7", "4"]);
  console.log({ from, after374 });
})();
```

```js
// 5. What the shell is told. A fake shell in this tab records the messages. Jump to 372, run
//    step 2, read window.__svShell. Then jump to 100, jump to 373, read it again. Run 2026-12-07:
//    both gave one message, { type: "page-changed", page: 373, totalPages: 373, book: "standard" }
window.__svShell = [];
window.ReactNativeWebView = { postMessage: (s) => window.__svShell.push(JSON.parse(s)) };
```

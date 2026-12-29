/* Spam check for this site's forms; the server's half is form_guard. The same file is on each of Chris's small sites.
     <script src="form-check.js" data-key="<Turnstile site key>" data-posts="/api/signup" data-email="info@site.org"></script>
   Submit buttons marked data-human stay off until Cloudflare's check passes. Without a key they are left alone. A new
   token is fetched after every use. If the check cannot load, one line says so and gives another way in. */
(function () {
  var me = document.currentScript.dataset, KEY = me.key || '', OPENED = Date.now();
  var POSTS = (me.posts || '').split(' ').filter(Boolean);
  if (window.__formCheck || !window.fetch || !window.MutationObserver) return;
  window.__formCheck = true;
  var trap = document.createElement('input');       // no person sees or reaches it
  trap.name = 'fax_number'; trap.tabIndex = -1; trap.autocomplete = 'off';
  trap.setAttribute('aria-hidden', 'true');
  trap.style.cssText = 'position:absolute;left:-9999px;width:1px;height:1px';
  var token = '', broken = false, widget = null, timer, buttons = [];

  function line() {
    return broken && !token ? 'The spam check did not load. Turn off your ad blocker and reload the page'
      + (me.email ? ', or email ' + me.email + '.' : '.') : '';
  }
  function on(v) { return v[0] * 0.3 + v[1] * 0.59 + v[2] * 0.11 < 140 ? '#fff' : '#222'; }
  function ink(el) {                                // readable on whatever is behind the line
    for (var e = el.parentElement; e; e = e.parentElement) {
      var c = getComputedStyle(e), v = (c.backgroundColor.match(/[\d.]+/g) || []).map(Number);
      if (v.length > 2 && (v.length < 4 || v[3] > 0.5)) return on(v);
      var g = c.backgroundImage.match(/gradient.*?rgba?\(([^)]+)/);
      if (g) { v = g[1].match(/[\d.]+/g); if (v.length < 4 || v[3] > 0.5) return on(v); }
      if (c.backgroundImage.indexOf('url(') >= 0) return '';
    }
    return '#222';
  }
  function paint(b) {
    var off = b.pageOff || (!!KEY && !token);
    if (b.el.disabled !== off) b.el.disabled = off;
    b.watch.takeRecords();                          // our own change, not the page's
    if (b.note.textContent !== line()) b.note.textContent = line();
    b.note.style.display = line() ? '' : 'none';
    if (line()) b.note.style.color = ink(b.note);
  }
  function show() { buttons.forEach(paint); }
  function find() {
    document.querySelectorAll('[data-human]').forEach(function (el) {
      if (buttons.some(function (b) { return b.el === el; })) return;
      var b = { el: el, pageOff: el.disabled, note: document.createElement('p') };
      b.note.setAttribute('role', 'status');
      b.note.style.cssText = 'font-size:14px;line-height:1.4;margin:8px 0 0;display:none';
      for (var at = el, box; (box = at.parentElement) !== document.body && at.tagName !== 'FORM'; at = box) {   // under a row, not squeezed into it
        var c = getComputedStyle(box);
        if (!/flex|grid/.test(c.display) || (/flex/.test(c.display) && c.flexDirection.indexOf('column') === 0)) break;
      }
      at.insertAdjacentElement('afterend', b.note);
      b.watch = new MutationObserver(function () { b.pageOff = el.disabled; paint(b); });
      b.watch.observe(el, { attributes: true, attributeFilter: ['disabled'] });
      buttons.push(b);
      paint(b);
    });
  }
  function fail() { broken = true; show(); }
  function late() { clearTimeout(timer); timer = setTimeout(function () { if (!token) fail(); }, 10000); }
  function fresh() {
    if (!KEY) return;
    token = '';
    show();
    try { turnstile.reset(widget); } catch (e) {}
    late();
  }
  window.__formCheckReady = function () {
    var box = document.createElement('div');
    box.style.cssText = 'position:fixed;right:8px;bottom:8px;z-index:2147483000';
    document.body.appendChild(box);
    widget = turnstile.render(box, {
      sitekey: KEY, appearance: 'interaction-only',
      callback: function (t) { token = t; broken = false; show(); },
      'expired-callback': fresh,
      'error-callback': function () { if (!token) fail(); return true; }
    });
  };
  function start() {
    document.body.appendChild(trap);
    if (!KEY) return;
    find();
    new MutationObserver(find).observe(document.body, { childList: true, subtree: true });
    var s = document.createElement('script');
    s.src = 'https://challenges.cloudflare.com/turnstile/v0/api.js?render=explicit&onload=__formCheckReady';
    s.async = true;
    s.onerror = fail;
    document.head.appendChild(s);
    late();
  }
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', start); else start();

  function proof() {
    return { 'cf-turnstile-response': token, open_seconds: ((Date.now() - OPENED) / 1000).toFixed(1), fax_number: trap.value };
  }
  // A form that posts the plain way
  document.addEventListener('submit', function (ev) {
    var f = ev.target, p = proof();
    if (!f.querySelector || !f.querySelector('[data-human]')) return;
    Object.keys(p).forEach(function (k) {
      var i = f.querySelector('input[type=hidden][name="' + k + '"]') || document.createElement('input');
      i.type = 'hidden'; i.name = k; i.value = p[k];
      f.appendChild(i);
    });
  }, true);
  // A form sent by the page's own script
  var send = window.fetch;
  window.fetch = function (url, opt) {
    var path = String((url && url.url) || url).split(/[?#]/)[0].replace(/^https?:\/\/[^/]+/, '');
    if (!opt || String(opt.method).toUpperCase() !== 'POST' || POSTS.indexOf(path) < 0) return send.apply(window, arguments);
    var again = Object.assign({}, opt), p = proof();
    if (opt.body instanceof FormData) Object.keys(p).forEach(function (k) { opt.body.set(k, p[k]); });
    else try { again.body = JSON.stringify(Object.assign(JSON.parse(opt.body), p)); } catch (e) {}
    fresh();
    return send.call(window, url, again);
  };
})();

// Replay bar, shared by the replay versions of both pages (/replay and
// /replay/system). The cursor lives in the web server, so every open replay
// page shows the same step. Each page defines window.onReplayState(state),
// called whenever the stop changes, with the UI state at that stop (the end
// of a stage of a cycle, see Stager in server.py; in a test case recording:
// each step of the test case until the system is back to normal, see
// TestStager):
//   {cursor, markers, workers, view, system}
(function () {
  const css = `
    #replayBar { position:sticky; top:0; z-index:50; display:flex; align-items:center; gap:8px;
                 flex-wrap:wrap; padding:8px 20px; background:#1e293b; color:#e2e8f0;
                 font:13px system-ui, sans-serif; }
    #replayBar .tag { font-weight:700; font-size:11px; letter-spacing:.05em; background:#7c3aed;
                      color:#fff; padding:3px 8px; border-radius:10px; }
    #replayBar select, #replayBar button { font:inherit; font-size:12px; border:0; border-radius:4px;
                      padding:4px 8px; background:#334155; color:#e2e8f0; cursor:pointer; }
    #replayBar button:disabled { opacity:.35; cursor:default; }
    #replayBar select { max-width:300px; }
    #replayBar input[type=range] { flex:1; min-width:120px; accent-color:#a78bfa; }
    #replayBar .pos { font:12px ui-monospace, monospace; white-space:nowrap; }
    #replayBar a { color:#c4b5fd; text-decoration:none; font-size:12px; }
    #replayDesc { flex-basis:100%; font:12px ui-monospace, monospace; color:#fde68a;
                  white-space:nowrap; overflow:hidden; text-overflow:ellipsis; }
    body.replay .live-only { pointer-events:none; opacity:.35; }`;
  const style = document.createElement('style');
  style.textContent = css;
  document.head.appendChild(style);
  document.body.classList.add('replay');

  const bar = document.createElement('div');
  bar.id = 'replayBar';
  bar.innerHTML = `
    <span class="tag">REPLAY</span>
    <select id="rpMarker" title="recording: starts at a scenario run, dispatcher run or test case"></select>
    <button id="rpFirst" title="start of the recording (Home)">⏮</button>
    <button id="rpPrev" title="previous stage (←)">◀ stage</button>
    <button id="rpNext" title="next stage (→)">stage ▶</button>
    <button id="rpLast" title="last stage (End)">⏭</button>
    <input type="range" id="rpSlider" min="0" max="0" value="0">
    <span class="pos" id="rpPos">no recording</span>
    <a id="rpLive" href="/">live view ↗</a>
    <div id="replayDesc"></div>`;
  document.body.insertBefore(bar, document.body.firstChild);
  const $ = id => document.getElementById(id);

  let version = null, cursor = null, markersKey = '', busy = false;

  async function post(body) {
    if (busy) return;
    busy = true;
    try {
      const r = await fetch('/api/replay', {method: 'POST', headers: {'Content-Type': 'application/json'},
                                            body: JSON.stringify(body)});
      if (!r.ok) $('replayDesc').textContent = (await r.json()).error;
    } finally { busy = false; }
    tick();
  }
  const step = delta => cursor && post({action: 'step', delta});
  const seek = n => cursor && post({action: 'seek', step: n});

  function renderBar(cur, markers) {
    const key = markers.map(m => m.id).join();
    if (key !== markersKey) {
      markersKey = key;
      $('rpMarker').innerHTML = markers.length
        ? markers.map(m => `<option value="${m.id}">${new Date(m.ts * 1000).toLocaleTimeString()} · ${m.title}</option>`).join('')
        : '<option value="">nothing recorded yet</option>';
    }
    if (cur && document.activeElement !== $('rpMarker')) $('rpMarker').value = cur.marker.id;
    const n = cur ? cur.steps : 0, k = cur ? cur.step : 0;
    $('rpFirst').disabled = $('rpPrev').disabled = !cur || k === 0;
    $('rpNext').disabled = $('rpLast').disabled = !cur || k >= n;
    $('rpSlider').max = n;
    if (document.activeElement !== $('rpSlider')) $('rpSlider').value = k;
    $('rpPos').textContent = cur ? `stop ${k} / ${n} · +${cur.t_rel.toFixed(1)} s` : 'no recording';
    $('replayDesc').textContent = cur ? cur.desc
      : markers.length ? 'select a recording'
      : 'nothing recorded yet: run a scenario, start the dispatcher or run a test case on the live page';
  }

  async function tick() {
    try {
      const st = await (await fetch('/api/replay/state' + (version !== null ? `?since=${version}` : ''))).json();
      cursor = st.cursor;
      // nothing open yet: open the newest recording
      if (!cursor && st.markers.length && !busy) return post({action: 'open', marker: st.markers[0].id});
      renderBar(cursor, st.markers);
      if (!st.unchanged) {
        version = cursor ? cursor.version : null;
        if (window.onReplayState) window.onReplayState(st);
      }
    } catch (e) { $('replayDesc').textContent = 'web server unreachable'; }
  }

  $('rpMarker').onchange = () => { if ($('rpMarker').value) post({action: 'open', marker: +$('rpMarker').value}); $('rpMarker').blur(); };
  $('rpFirst').onclick = () => seek(0);
  $('rpPrev').onclick = () => step(-1);
  $('rpNext').onclick = () => step(1);
  $('rpLast').onclick = () => seek(1e9);
  $('rpSlider').onchange = () => { seek(+$('rpSlider').value); $('rpSlider').blur(); };
  document.addEventListener('keydown', e => {
    if (['INPUT', 'SELECT', 'TEXTAREA'].includes(document.activeElement.tagName)) return;
    const k = {ArrowLeft: () => step(-1), ArrowRight: () => step(1),
               Home: () => seek(0), End: () => seek(1e9)}[e.key];
    if (k) { e.preventDefault(); k(); }
  });
  // the live page of the same kind: main page or diagram
  window.setReplayLiveLink = href => { $('rpLive').href = href; };
  tick();
  setInterval(tick, 300);
})();

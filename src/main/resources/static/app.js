/* RabbitMQ 通信模式可视化看板 — 原生 JS（无构建、无依赖） */
(function () {
  'use strict';

  var SVG_NS = 'http://www.w3.org/2000/svg';

  var API = {
    topology: '/api/topology',
    messages: '/api/messages',
    status: '/api/status',
    events: '/api/events',
    consumer: function (pattern, name, action) {
      return '/api/consumers/' + encodeURIComponent(pattern) + '/' +
        encodeURIComponent(name) + '/' + action;
    }
  };

  var KIND_TEXT = { producer: '生产者 Producer', exchange: '交换机 Exchange', queue: '队列 Queue', consumer: '消费者 Consumer' };
  var KIND_ORDER = ['producer', 'exchange', 'queue', 'consumer'];

  var COLORS = {
    produced: '#38bdf8',
    consumed: '#34d399',
    delayed: '#fb923c',
    deadLettered: '#f87171',
    nacked: '#f87171',
    rpcReply: '#a78bfa'
  };

  var TYPE_TEXT = {
    produced: 'produced',
    consumed: 'consumed',
    nacked: 'nacked',
    deadLettered: 'deadLettered',
    delayed: 'delayed',
    confirmed: 'confirmed',
    returned: 'returned',
    rpcReply: 'rpcReply',
    consumerState: 'consumerState'
  };

  var state = {
    patterns: [],
    currentType: null,
    status: null,
    consumerRuntime: {},      // pattern -> { name -> boolean }
    consumerFailed: {},       // key "pattern/name" -> error text
    events: [],
    eventKeys: new Set(),
    eventFilter: 'current',
    selectedTrace: null,
    layout: null,
    queueDom: { key: null, map: new Map() },
    anim: { dots: [], running: false, rafId: 0 },
    traceTiming: new Map(),   // traceId -> 动画时间轴，保证 生产→队列→消费 顺序播放
    statusTimer: null,
    polling: false,
    lastStatusError: null
  };

  var $ = function (id) { return document.getElementById(id); };

  function el(tag, cls, text) {
    var node = document.createElement(tag);
    if (cls) node.className = cls;
    if (text != null) node.textContent = String(text);
    return node;
  }

  function svgEl(tag, attrs) {
    var node = document.createElementNS(SVG_NS, tag);
    if (attrs) {
      Object.keys(attrs).forEach(function (k) { node.setAttribute(k, attrs[k]); });
    }
    return node;
  }

  function clamp(v, min, max) { return Math.min(max, Math.max(min, v)); }

  function debounce(fn, wait) {
    var timer = null;
    return function () {
      var args = arguments, self = this;
      clearTimeout(timer);
      timer = setTimeout(function () { fn.apply(self, args); }, wait);
    };
  }

  function nowMs() { return Date.now(); }

  function formatTime(ts) {
    var d = new Date(ts || Date.now());
    var p2 = function (n, l) { return String(n).padStart(l || 2, '0'); };
    return p2(d.getHours()) + ':' + p2(d.getMinutes()) + ':' + p2(d.getSeconds()) + '.' + p2(d.getMilliseconds(), 3);
  }

  function formatDelay(ms) {
    if (ms == null) return '-';
    var n = Number(ms);
    if (isNaN(n)) return String(ms);
    if (n >= 1000) return (n / 1000).toFixed(n % 1000 === 0 ? 0 : 1) + 's';
    return n + 'ms';
  }

  /* ---------------- API 封装 ---------------- */
  function parseBody(res) {
    return res.text().then(function (text) {
      if (!text) return null;
      try { return JSON.parse(text); } catch (e) { return { message: text }; }
    });
  }

  function apiGet(url) {
    return fetch(url, { headers: { Accept: 'application/json' }, cache: 'no-store' })
      .then(function (res) {
        return parseBody(res).then(function (body) {
          if (!res.ok) throw new Error((body && body.message) || ('HTTP ' + res.status));
          if (body && typeof body.code === 'number' && body.code !== 0) {
            throw new Error(body.message || '请求失败');
          }
          return body ? body.data : null;
        });
      });
  }

  function apiPost(url, payload) {
    return fetch(url, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Accept: 'application/json' },
      body: JSON.stringify(payload || {})
    }).then(function (res) {
      return parseBody(res).then(function (body) {
        if (!res.ok) throw new Error((body && body.message) || ('HTTP ' + res.status));
        if (body && typeof body.code === 'number' && body.code !== 0) {
          throw new Error(body.message || '请求失败');
        }
        return body ? body.data : null;
      });
    });
  }

  /* ---------------- Toast ---------------- */
  function toast(message, kind, duration) {
    var host = $('toastHost');
    if (!host) return;
    var node = el('div', 'toast toast-' + (kind || 'info'), message);
    host.appendChild(node);
    requestAnimationFrame(function () { node.classList.add('show'); });
    setTimeout(function () {
      node.classList.remove('show');
      setTimeout(function () { node.remove(); }, 260);
    }, duration || 3200);
  }

  /* ---------------- 错误提示 ---------------- */
  function showError(message) {
    var banner = $('mainError');
    if (!message) { banner.classList.add('hidden'); return; }
    $('mainErrorText').textContent = message;
    banner.classList.remove('hidden');
  }

  /* ---------------- 拓扑加载 ---------------- */
  function loadTopology() {
    showError('');
    apiGet(API.topology).then(function (data) {
      var patterns = (data && data.patterns) || [];
      if (!patterns.length) throw new Error('拓扑数据为空');
      patterns.forEach(preparePattern);
      state.patterns = patterns;
      renderPatternList();
      var wanted = state.currentType;
      var exists = patterns.some(function (p) { return p.type === wanted; });
      selectPattern(exists ? wanted : patterns[0].type);
    }).catch(function (err) {
      showError('加载拓扑失败：' + err.message + '（请确认后端已启动）');
      $('patternTitle').textContent = '无法加载拓扑';
      $('patternDesc').textContent = '请点击上方「重试」重新加载。';
    });
  }

  function preparePattern(p) {
    p.nodes = p.nodes || [];
    p.edges = p.edges || [];
    p.form = p.form || {};
    p._nodeById = new Map();
    p._adj = new Map();
    p.nodes.forEach(function (n) { p._nodeById.set(n.id, n); });
    function resolve(ref) {
      if (ref == null) return null;
      if (p._nodeById.has(ref)) return ref;
      var byName = p.nodes.find(function (n) { return n.name === ref || n.label === ref || n.id === ref; });
      if (byName) return byName.id;
      var lower = String(ref).toLowerCase();
      var byLoose = p.nodes.find(function (n) {
        return String(n.name || '').toLowerCase() === lower || String(n.id || '').toLowerCase() === lower;
      });
      return byLoose ? byLoose.id : null;
    }
    p._resolveRef = resolve;
    p._edges = [];
    p.edges.forEach(function (e) {
      var from = resolve(e.from), to = resolve(e.to);
      if (!from || !to) return;
      p._edges.push({ from: from, to: to, label: e.label || '' });
      if (!p._adj.has(from)) p._adj.set(from, []);
      p._adj.get(from).push(to);
    });
  }

  function currentPattern() {
    if (!state.currentType) return null;
    return state.patterns.find(function (p) { return p.type === state.currentType; }) || null;
  }

  function findNodeId(p, kind, name) {
    if (!p || name == null || name === '') return null;
    var hit = p.nodes.find(function (n) { return n.kind === kind && n.name === name; });
    if (hit) return hit.id;
    hit = p.nodes.find(function (n) { return n.kind === kind && (n.id === name || n.label === name); });
    return hit ? hit.id : null;
  }

  function firstNodeIdOfKind(p, kind) {
    var hit = p && p.nodes.find(function (n) { return n.kind === kind; });
    return hit ? hit.id : null;
  }

  function findPath(p, from, to) {
    if (!p || !from || !to) return null;
    if (from === to) return [from];
    var prev = new Map();
    prev.set(from, null);
    var queue = [from];
    while (queue.length) {
      var cur = queue.shift();
      var nexts = p._adj.get(cur) || [];
      for (var i = 0; i < nexts.length; i++) {
        var nxt = nexts[i];
        if (prev.has(nxt)) continue;
        prev.set(nxt, cur);
        if (nxt === to) {
          var path = [to];
          var x = cur;
          while (x != null) { path.unshift(x); x = prev.get(x); }
          return path;
        }
        queue.push(nxt);
      }
    }
    return null;
  }

  /* ---------------- 模式列表 ---------------- */
  function renderPatternList() {
    var host = $('patternList');
    host.innerHTML = '';
    state.patterns.forEach(function (p) {
      var btn = el('button', 'pattern-item');
      btn.type = 'button';
      btn.dataset.type = p.type;
      btn.appendChild(el('span', 'pattern-item-dot'));
      var body = el('span', 'pattern-item-body');
      body.appendChild(el('span', 'pattern-item-title', p.title || p.type));
      body.appendChild(el('span', 'pattern-item-type', p.type));
      btn.appendChild(body);
      btn.addEventListener('click', function () { selectPattern(p.type); });
      host.appendChild(btn);
    });
    $('patternCount').textContent = state.patterns.length + ' 个';
  }

  function markActivePattern() {
    Array.prototype.forEach.call($('patternList').children, function (btn) {
      var active = btn.dataset.type === state.currentType;
      btn.classList.toggle('active', active);
      if (active) btn.setAttribute('aria-current', 'true');
      else btn.removeAttribute('aria-current');
    });
  }

  function selectPattern(type) {
    var p = state.patterns.find(function (x) { return x.type === type; });
    if (!p) return;
    state.currentType = type;
    state.selectedTrace = null;
    markActivePattern();
    $('patternTitle').textContent = p.title || p.type;
    $('patternDesc').textContent = p.description || '';
    var badge = $('patternTypeBadge');
    badge.textContent = p.type;
    badge.classList.remove('hidden');
    renderForm(p);
    hideRpcReply();
    state.queueDom = { key: null, map: new Map() };
    renderConsumers();
    renderQueues();
    renderEvents();
    relayout();
  }

  /* ---------------- 布局计算 ---------------- */
  var NODE_H = 60;
  var PAD_X = 22, PAD_TOP = 26, PAD_BOTTOM = 26;

  function computeLayoutData(pattern, W) {
    var cols = KIND_ORDER.map(function (kind) {
      return { kind: kind, nodes: pattern.nodes.filter(function (n) { return n.kind === kind; }) };
    }).filter(function (c) { return c.nodes.length > 0; });

    var colIndex = new Map();
    cols.forEach(function (col, ci) {
      col.nodes.forEach(function (n) { colIndex.set(n.id, ci); });
    });

    var hasBack = pattern._edges.some(function (e) {
      var a = colIndex.get(e.from), b = colIndex.get(e.to);
      return a != null && b != null && b <= a;
    });

    var gapX = cols.length > 1 ? clamp(W * 0.055, 34, 72) : 0;
    var nodeW = cols.length ? (W - PAD_X * 2 - gapX * (cols.length - 1)) / cols.length : 200;
    nodeW = clamp(nodeW, 122, 208);
    var totalW = nodeW * cols.length + gapX * (cols.length - 1);
    var offsetX = Math.max(PAD_X, (W - totalW) / 2);
    var maxCount = Math.max.apply(null, cols.map(function (c) { return c.nodes.length; }).concat([1]));
    var extraBottom = hasBack ? 68 : 0;
    var minH = PAD_TOP + PAD_BOTTOM + maxCount * NODE_H + (maxCount - 1) * 26 + 26 + extraBottom;
    var H = Math.max(360, minH);

    var boxes = new Map();
    cols.forEach(function (col, ci) {
      var x = offsetX + ci * (nodeW + gapX) + nodeW / 2;
      var top = PAD_TOP + NODE_H / 2;
      var bottom = H - PAD_BOTTOM - NODE_H / 2 - extraBottom;
      var count = col.nodes.length;
      col.nodes.forEach(function (node, i) {
        var y = count === 1 ? (top + bottom) / 2 : top + ((bottom - top) * i) / (count - 1);
        boxes.set(node.id, {
          node: node, col: ci, x: x, y: y, w: nodeW, h: NODE_H,
          left: x - nodeW / 2, top: y - NODE_H / 2, right: x + nodeW / 2, bottom: y + NODE_H / 2
        });
      });
    });

    return { cols: cols, boxes: boxes, width: W, height: H, hasBack: hasBack };
  }

  function edgeGeometry(a, b) {
    var forward = b.x > a.x + 1;
    if (forward) {
      var sx = a.right, sy = a.y, ex = b.left, ey = b.y;
      var dx = ex - sx;
      var c = Math.max(34, dx * 0.5);
      return {
        d: 'M ' + sx + ' ' + sy + ' C ' + (sx + c) + ' ' + sy + ', ' + (ex - c) + ' ' + ey + ', ' + ex + ' ' + ey,
        forward: true, start: [sx, sy], end: [ex, ey]
      };
    }
    var bx1 = a.x, by1 = a.bottom, bx2 = b.x, by2 = b.bottom;
    var drop = clamp(42 + Math.abs(bx1 - bx2) * 0.14, 46, 96);
    return {
      d: 'M ' + bx1 + ' ' + by1 + ' C ' + bx1 + ' ' + (by1 + drop) + ', ' + bx2 + ' ' + (by2 + drop) + ', ' + bx2 + ' ' + by2,
      forward: false, start: [bx1, by1], end: [bx2, by2], drop: drop
    };
  }

  function cancelAnimations() {
    if (state.anim.rafId) cancelAnimationFrame(state.anim.rafId);
    state.anim.rafId = 0;
    state.anim.running = false;
    state.anim.dots.forEach(function (a) {
      if (a.dot && a.dot.parentNode) a.dot.remove();
      if (a.pathEl && a.pathEl.parentNode) a.pathEl.remove();
    });
    state.anim.dots = [];
  }

  function relayout() {
    var p = currentPattern();
    if (!p) return;
    var scroll = $('stageScroll');
    var availW = scroll.clientWidth || 900;
    var W = Math.max(availW, 640);
    var data = computeLayoutData(p, W);
    cancelAnimations();

    var stage = $('stage');
    stage.style.width = W + 'px';
    stage.style.height = data.height + 'px';

    var svg = $('canvasSvg');
    svg.innerHTML = '';
    svg.setAttribute('width', W);
    svg.setAttribute('height', data.height);
    svg.setAttribute('viewBox', '0 0 ' + W + ' ' + data.height);

    var defs = svgEl('defs');
    defs.innerHTML =
      '<marker id="edgeArrow" viewBox="0 0 10 10" refX="8.5" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse">' +
      '<path d="M 0 1 L 9 5 L 0 9 z" fill="rgba(140,166,224,0.85)"></path></marker>' +
      '<marker id="edgeArrowBack" viewBox="0 0 10 10" refX="8.5" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse">' +
      '<path d="M 0 1 L 9 5 L 0 9 z" fill="rgba(167,139,250,0.9)"></path></marker>';
    svg.appendChild(defs);

    var gEdges = svgEl('g', { 'class': 'edges' });
    var gLabels = svgEl('g', { 'class': 'edge-labels' });
    var gAnim = svgEl('g', { 'class': 'anims' });
    svg.appendChild(gEdges);
    svg.appendChild(gLabels);
    svg.appendChild(gAnim);

    // 节点 DOM
    var nodeLayer = $('nodeLayer');
    nodeLayer.innerHTML = '';
    data.boxes.forEach(function (box) {
      var n = box.node;
      var nodeEl = el('div', 'node node-kind-' + n.kind);
      nodeEl.dataset.nodeId = n.id;
      nodeEl.style.left = box.left + 'px';
      nodeEl.style.top = box.top + 'px';
      nodeEl.style.width = box.w + 'px';
      nodeEl.style.height = box.h + 'px';
      nodeEl.title = (KIND_TEXT[n.kind] || n.kind) + (n.name ? ' · ' + n.name : '');
      nodeEl.appendChild(el('span', 'node-kind-tag', KIND_TEXT[n.kind] || n.kind));
      nodeEl.appendChild(el('span', 'node-label', n.label || n.name || n.id));
      if (n.name && n.name !== (n.label || '')) nodeEl.appendChild(el('span', 'node-name', n.name));
      box.el = nodeEl;
      nodeLayer.appendChild(nodeEl);
    });

    // 边 + 标签
    var labelData = [];
    p._edges.forEach(function (e) {
      var a = data.boxes.get(e.from), b = data.boxes.get(e.to);
      if (!a || !b) return;
      var geo = edgeGeometry(a, b);
      var path = svgEl('path', {
        d: geo.d,
        'class': 'edge' + (geo.forward ? '' : ' edge-back'),
        'marker-end': geo.forward ? 'url(#edgeArrow)' : 'url(#edgeArrowBack)'
      });
      gEdges.appendChild(path);
      if (e.label) {
        var len = path.getTotalLength();
        var pt = path.getPointAtLength(len * 0.5);
        labelData.push({ x: pt.x, y: pt.y, text: e.label });
      }
    });
    labelData.forEach(function (lb) {
      var text = String(lb.text);
      if (text.length > 20) text = text.slice(0, 19) + '…';
      var t = svgEl('text', { x: lb.x, y: lb.y - 5, 'class': 'edge-label' });
      t.textContent = text;
      gLabels.appendChild(t);
    });

    state.layout = {
      pattern: p, width: W, height: data.height, boxes: data.boxes,
      svg: svg, gAnim: gAnim, gEdges: gEdges, gLabels: gLabels
    };
  }

  function nodeElement(nodeId) {
    if (!state.layout) return null;
    var box = state.layout.boxes.get(nodeId);
    return box ? box.el : null;
  }

  function pulseClass(nodeId, cls, ms) {
    var nodeEl = nodeElement(nodeId);
    if (!nodeEl) return;
    nodeEl.classList.remove(cls, 'hit');
    void nodeEl.offsetWidth;
    nodeEl.classList.add(cls);
    setTimeout(function () { nodeEl.classList.remove(cls); }, ms || 760);
  }

  function highlightNode(nodeId) { pulseClass(nodeId, 'hit', 720); }
  function flashNode(nodeId, kind) { pulseClass(nodeId, kind === 'bad' ? 'flash-bad' : 'flash-ok', 760); }

  function showFloater(nodeId, text, kind) {
    if (!state.layout) return;
    var box = state.layout.boxes.get(nodeId);
    if (!box) return;
    var layer = $('floatLayer');
    var node = el('div', 'floater floater-' + (kind || 'info'), text);
    node.style.left = (box.x + (Math.random() * 26 - 13)) + 'px';
    node.style.top = (box.top - 4) + 'px';
    layer.appendChild(node);
    setTimeout(function () { node.remove(); }, 1600);
  }

  /* ---------------- 消息动画引擎 ---------------- */
  function measurePathLength(d) {
    var svg = state.layout && state.layout.svg;
    if (!svg) return 0;
    var tmp = svgEl('path', { d: d });
    tmp.setAttribute('visibility', 'hidden');
    svg.appendChild(tmp);
    var len = 0;
    try { len = tmp.getTotalLength(); } catch (e) { len = 0; }
    tmp.remove();
    return len;
  }

  function animateAlongPath(nodeIds, color, opts) {
    opts = opts || {};
    var layout = state.layout;
    if (!layout) return;
    var clean = [];
    nodeIds.forEach(function (id) {
      if (layout.boxes.has(id) && clean[clean.length - 1] !== id) clean.push(id);
    });
    if (!clean.length) return;
    if (clean.length === 1) { highlightNode(clean[0]); return; }
    if (state.anim.dots.length > 70) return;

    var segs = [];
    var segLens = [];
    var totalApprox = 0;
    for (var i = 0; i < clean.length - 1; i++) {
      var a = layout.boxes.get(clean[i]);
      var b = layout.boxes.get(clean[i + 1]);
      var geo = edgeGeometry(a, b);
      segs.push(geo.d);
      var len = measurePathLength(geo.d);
      if (!len) len = Math.max(1, Math.hypot(b.x - a.x, b.y - a.y));
      segLens.push(len);
      totalApprox += len;
    }
    var combined = segs.join(' ');
    var pathEl = svgEl('path', { d: combined, fill: 'none', stroke: 'none' });
    layout.gAnim.appendChild(pathEl);
    var total = 0;
    try { total = pathEl.getTotalLength(); } catch (e) { total = 0; }
    if (!total || !isFinite(total)) total = totalApprox;

    // 计算途经节点的进度（按分段长度累计）
    var waypoints = [];
    var cum = 0;
    for (var j = 0; j < clean.length; j++) {
      if (j > 0) cum += segLens[j - 1];
      var frac = j === clean.length - 1 ? 1 : (total > 0 ? cum / total : j / (clean.length - 1));
      waypoints.push({ nodeId: clean[j], frac: clamp(frac, 0, 1) });
    }

    var halo = svgEl('circle', { r: 11, 'class': 'msg-dot-halo', fill: color, opacity: 0 });
    var dot = svgEl('circle', { r: 6, 'class': 'msg-dot', fill: color, opacity: 0, style: 'color:' + color });
    layout.gAnim.appendChild(halo);
    layout.gAnim.appendChild(dot);

    var anim = {
      pathEl: pathEl, dot: dot, halo: halo, total: total,
      duration: opts.duration || 620, delay: opts.delay || 0,
      startAt: null, waypoints: waypoints, nextWp: 0,
      onDone: opts.onDone || null
    };
    state.anim.dots.push(anim);
    ensureAnimLoop();
  }

  function ensureAnimLoop() {
    if (state.anim.running) return;
    state.anim.running = true;
    state.anim.rafId = requestAnimationFrame(stepAnimations);
  }

  function stepAnimations(now) {
    var list = state.anim.dots;
    for (var i = list.length - 1; i >= 0; i--) {
      var a = list[i];
      if (a.startAt == null) a.startAt = now + a.delay;
      if (now < a.startAt) { a.dot.setAttribute('opacity', '0'); a.halo.setAttribute('opacity', '0'); continue; }
      var t = a.duration > 0 ? Math.min(1, (now - a.startAt) / a.duration) : 1;
      var pos;
      try { pos = a.pathEl.getPointAtLength(a.total * t); } catch (e) { pos = null; }
      if (pos) {
        a.dot.setAttribute('cx', pos.x);
        a.dot.setAttribute('cy', pos.y);
        a.dot.setAttribute('opacity', '1');
        a.halo.setAttribute('cx', pos.x);
        a.halo.setAttribute('cy', pos.y);
        a.halo.setAttribute('opacity', '0.28');
      }
      while (a.nextWp < a.waypoints.length && t >= a.waypoints[a.nextWp].frac) {
        highlightNode(a.waypoints[a.nextWp].nodeId);
        a.nextWp++;
      }
      if (t >= 1) {
        if (a.dot.parentNode) a.dot.remove();
        if (a.halo.parentNode) a.halo.remove();
        if (a.pathEl.parentNode) a.pathEl.remove();
        list.splice(i, 1);
        if (a.onDone) { try { a.onDone(); } catch (e) { /* ignore */ } }
      }
    }
    if (list.length) {
      state.anim.rafId = requestAnimationFrame(stepAnimations);
    } else {
      state.anim.running = false;
      state.anim.rafId = 0;
    }
  }

  /* ---------------- 事件 → 动画 ---------------- */
  // 同一 traceId 的动画按真实因果顺序播放：
  // produced 到达队列后，才播放 queue → consumer；consumed 结束后才播放 rpcReply；
  // deadLettered 在 nack 之后沿死信链路流动，死信消费者消费同样等待其到达。
  function getTraceTiming(traceId) {
    var key = traceId || 'unknown';
    var timing = state.traceTiming.get(key);
    if (!timing) {
      timing = { queueArrive: {}, exchangeArrive: 0, producedDoneAt: 0, consumedDoneAt: 0 };
      state.traceTiming.set(key, timing);
      if (state.traceTiming.size > 300) {
        var oldest = state.traceTiming.keys().next().value;
        state.traceTiming.delete(oldest);
      }
    }
    return timing;
  }

  function delayUntil(baseTime, extra) {
    if (!baseTime) return 0;
    return Math.max(0, baseTime - nowMs()) + (extra || 0);
  }

  function delayedCall(delay, fn) {
    if (delay <= 0) { fn(); return; }
    setTimeout(fn, delay);
  }

  function animateEvent(ev) {
    var p = currentPattern();
    var layout = state.layout;
    if (!p || !layout) return;
    var producerId = firstNodeIdOfKind(p, 'producer');
    var timing = getTraceTiming(ev.traceId);
    var now = nowMs();

    switch (ev.type) {
      case 'produced': {
        var targets = [];
        (ev.queues || []).forEach(function (q) {
          var id = findNodeId(p, 'queue', q);
          if (id && !targets.some(function (x) { return x.id === id; })) {
            targets.push({ id: id, queue: q });
          }
        });
        if (!targets.length) {
          var exId = findNodeId(p, 'exchange', ev.exchange) || firstNodeIdOfKind(p, 'exchange');
          if (exId) targets.push({ id: exId, queue: null });
        }
        if (producerId) highlightNode(producerId);
        var pDuration = 620;
        var maxArrive = now;
        targets.forEach(function (target, idx) {
          var delay = idx * 80;
          var arrive = now + delay + pDuration;
          if (target.queue) timing.queueArrive[target.queue] = arrive;
          else timing.exchangeArrive = Math.max(timing.exchangeArrive || 0, arrive);
          maxArrive = Math.max(maxArrive, arrive);
          if (!producerId) { highlightNode(target.id); return; }
          var path = findPath(p, producerId, target.id) || [producerId, target.id];
          animateAlongPath(path, COLORS.produced, { delay: delay, duration: pDuration });
        });
        timing.producedDoneAt = maxArrive;
        break;
      }
      case 'consumed': {
        var qId = findNodeId(p, 'queue', ev.queue);
        var cId = findNodeId(p, 'consumer', ev.consumerName);
        var cWait = delayUntil(timing.queueArrive[ev.queue] || timing.producedDoneAt, 60);
        var cDuration = 560;
        if (qId && cId) {
          var cpath = findPath(p, qId, cId) || [qId, cId];
          animateAlongPath(cpath, COLORS.consumed, {
            delay: cWait,
            duration: cDuration,
            onDone: function () {
              flashNode(cId, 'ok');
              showFloater(cId, ev.durationMs != null ? '耗时 ' + ev.durationMs + ' ms' : '已消费', 'ok');
            }
          });
        } else {
          delayedCall(cWait + cDuration, function () {
            if (cId) flashNode(cId, 'ok');
            else if (qId) highlightNode(qId);
          });
        }
        timing.consumedDoneAt = Math.max(timing.consumedDoneAt || 0, now + cWait + cDuration);
        break;
      }
      case 'nacked': {
        var nqId = findNodeId(p, 'queue', ev.queue);
        var ncId = findNodeId(p, 'consumer', ev.consumerName);
        var nWait = delayUntil(timing.queueArrive[ev.queue] || timing.producedDoneAt, 60);
        var nDuration = 420;
        if (nqId && ncId) {
          var npath = findPath(p, nqId, ncId) || [nqId, ncId];
          animateAlongPath(npath, COLORS.nacked, {
            delay: nWait,
            duration: nDuration,
            onDone: function () {
              flashNode(ncId, 'bad');
              showFloater(ncId, 'NACK 拒绝', 'bad');
            }
          });
        } else {
          delayedCall(nWait + nDuration, function () {
            var nId = ncId || nqId;
            if (nId) {
              flashNode(nId, 'bad');
              showFloater(nId, 'NACK 拒绝', 'bad');
            }
          });
        }
        break;
      }
      case 'deadLettered': {
        var fromId = findNodeId(p, 'queue', ev.fromQueue);
        var dlqId = findNodeId(p, 'queue', ev.dlq);
        var dlxId = findNodeId(p, 'exchange', ev.dlx);
        var isDelay = ev.pattern === 'DELAYED';
        var dWait = delayUntil(timing.queueArrive[ev.fromQueue] || timing.producedDoneAt, isDelay ? 80 : 520);
        var dDuration = 760;
        if (fromId && dlqId) {
          var dpath = findPath(p, fromId, dlqId);
          if (!dpath && dlxId) dpath = [fromId, dlxId, dlqId];
          if (!dpath) dpath = [fromId, dlqId];
          animateAlongPath(dpath, isDelay ? COLORS.delayed : COLORS.deadLettered, {
            delay: dWait,
            duration: dDuration,
            onDone: function () {
              showFloater(dlqId, isDelay ? '延迟到期 · 经 DLX 转入' : '进入死信队列', isDelay ? 'warn' : 'bad');
            }
          });
          timing.queueArrive[ev.dlq] = Math.max(timing.queueArrive[ev.dlq] || 0, now + dWait + dDuration);
        } else if (dlqId) {
          delayedCall(dWait, function () {
            flashNode(dlqId, isDelay ? 'ok' : 'bad');
            showFloater(dlqId, isDelay ? '延迟到期 · 经 DLX 转入' : '进入死信队列', isDelay ? 'warn' : 'bad');
          });
        }
        break;
      }
      case 'delayed': {
        var dqId = findNodeId(p, 'queue', ev.queue);
        var dlWait = delayUntil(timing.queueArrive[ev.queue] || timing.producedDoneAt, 80);
        if (dqId) {
          delayedCall(dlWait, function () {
            highlightNode(dqId);
            showFloater(dqId, '延迟 ' + formatDelay(ev.delayMs), 'warn');
          });
        }
        break;
      }
      case 'confirmed': {
        var cfId = findNodeId(p, 'exchange', ev.exchange) || producerId;
        var ok = ev.ack !== false;
        var cfWait = delayUntil(Math.max(timing.exchangeArrive || 0, timing.producedDoneAt), 80);
        delayedCall(cfWait, function () {
          if (cfId) {
            flashNode(cfId, ok ? 'ok' : 'bad');
            showFloater(cfId, ok ? 'ACK ✓' : 'NACK ✗', ok ? 'ok' : 'bad');
          }
        });
        break;
      }
      case 'returned': {
        var rtId = findNodeId(p, 'exchange', ev.exchange) || producerId;
        var rtWait = delayUntil(Math.max(timing.exchangeArrive || 0, timing.producedDoneAt), 80);
        delayedCall(rtWait, function () {
          if (rtId) {
            flashNode(rtId, 'bad');
            showFloater(rtId, 'RETURNED 无法路由', 'bad');
          }
        });
        break;
      }
      case 'rpcReply': {
        var serverId = firstNodeIdOfKind(p, 'consumer');
        var match = p.nodes.find(function (n) {
          return n.kind === 'consumer' && /rpc|server/i.test((n.name || '') + ' ' + (n.label || ''));
        });
        if (match) serverId = match.id;
        if (serverId && producerId) {
          var rpath = findPath(p, serverId, producerId) || [serverId, producerId];
          var rpWait = delayUntil(timing.consumedDoneAt || timing.producedDoneAt, 120);
          animateAlongPath(rpath, COLORS.rpcReply, {
            delay: rpWait,
            duration: 680,
            onDone: function () { showFloater(producerId, 'RPC 响应已返回', 'info'); }
          });
        }
        break;
      }
      default:
        break;
    }
  }

  /* ---------------- 发送表单 ---------------- */
  function fieldWrap(labelText, control, hint) {
    var wrap = el('div', 'field');
    var label = el('label', 'field-label', labelText);
    wrap.appendChild(label);
    wrap.appendChild(control);
    if (hint) wrap.appendChild(el('span', 'card-hint', hint));
    return wrap;
  }

  function inputEl(type, id, value) {
    var input = document.createElement('input');
    input.type = type;
    input.id = id;
    if (value != null) input.value = String(value);
    return input;
  }

  function selectEl(id, options) {
    var sel = document.createElement('select');
    sel.id = id;
    options.forEach(function (opt) {
      var o = document.createElement('option');
      o.value = opt.value;
      o.textContent = opt.text;
      sel.appendChild(o);
    });
    return sel;
  }

  function renderForm(p) {
    var formEl = $('sendForm');
    formEl.innerHTML = '';
    var form = p.form || {};

    // payload
    var payload = document.createElement('textarea');
    payload.id = 'f-payload';
    payload.rows = 2;
    payload.placeholder = '消息内容 payload';
    payload.value = form.defaultPayload != null ? String(form.defaultPayload) : 'hello';
    var payloadField = fieldWrap('消息内容 payload', payload);
    var payloadLabel = payloadField.querySelector('.field-label');
    payloadLabel.setAttribute('for', 'f-payload');
    payloadLabel.appendChild(el('span', 'req', '*'));
    formEl.appendChild(payloadField);

    var row1 = el('div', 'form-row');

    // count
    if (form.showCount) {
      var count = inputEl('number', 'f-count', 1);
      count.min = '1';
      count.max = '20';
      count.step = '1';
      var cf = fieldWrap('发送条数 count (1-20)', count);
      cf.querySelector('.field-label').setAttribute('for', 'f-count');
      row1.appendChild(cf);
    }

    // priority
    if (form.showPriority) {
      var priority = inputEl('number', 'f-priority', 5);
      priority.min = '0';
      priority.max = '10';
      priority.step = '1';
      var pf = fieldWrap('优先级 priority (0-10)', priority);
      pf.querySelector('.field-label').setAttribute('for', 'f-priority');
      row1.appendChild(pf);
    }

    // delay
    if (form.showDelay) {
      var delay = inputEl('number', 'f-delayMs', 3000);
      delay.min = '0';
      delay.step = '500';
      var df = fieldWrap('延迟毫秒 delayMs', delay);
      df.querySelector('.field-label').setAttribute('for', 'f-delayMs');
      row1.appendChild(df);
    }

    // scenario
    if (form.showScenario) {
      var scenario = selectEl('f-scenario', [
        { value: 'NORMAL', text: 'NORMAL — 正常路由 confirm.ok' },
        { value: 'NO_ROUTE', text: 'NO_ROUTE — 不存在路由 confirm.missing' }
      ]);
      var sf = fieldWrap('场景 scenario', scenario);
      sf.querySelector('.field-label').setAttribute('for', 'f-scenario');
      row1.appendChild(sf);
    }

    // trigger
    if (form.showTrigger) {
      var trigger = selectEl('f-trigger', [
        { value: 'NACK', text: 'NACK — 消费失败拒绝' }
      ]);
      var tf = fieldWrap('触发方式 trigger', trigger);
      tf.querySelector('.field-label').setAttribute('for', 'f-trigger');
      row1.appendChild(tf);
    }

    if (row1.children.length) formEl.appendChild(row1);

    // routingKey
    var options = Array.isArray(form.routingKeyOptions) ? form.routingKeyOptions : [];
    if (options.length) {
      var rk = inputEl('text', 'f-routingKey', form.defaultRoutingKey || options[0]);
      rk.setAttribute('list', 'routingKeyOptions');
      rk.placeholder = '选择或输入 routingKey';
      var list = document.createElement('datalist');
      list.id = 'routingKeyOptions';
      options.forEach(function (opt) {
        var o = document.createElement('option');
        o.value = opt;
        list.appendChild(o);
      });
      var rkField = fieldWrap('路由键 routingKey', rk);
      rkField.querySelector('.field-label').setAttribute('for', 'f-routingKey');
      rkField.appendChild(list);
      var chips = el('div', 'chips');
      options.forEach(function (opt) {
        var chip = el('button', 'chip', opt);
        chip.type = 'button';
        chip.addEventListener('click', function () {
          $('f-routingKey').value = opt;
          $('f-routingKey').focus();
        });
        chips.appendChild(chip);
      });
      rkField.appendChild(chips);
      formEl.appendChild(rkField);
    }

    // actions
    var actions = el('div', 'form-actions');
    var sendBtn = el('button', 'btn btn-primary');
    sendBtn.type = 'submit';
    sendBtn.id = 'sendBtn';
    sendBtn.textContent = '发送消息';
    actions.appendChild(sendBtn);

    if (p.type === 'PRIORITY') {
      var batchBtn = el('button', 'btn btn-accent', '批量发送低→高优先级 (1/5/9 × 2)');
      batchBtn.type = 'button';
      batchBtn.id = 'priorityBatchBtn';
      batchBtn.addEventListener('click', function () { sendPriorityBatch(batchBtn); });
      actions.appendChild(batchBtn);
      actions.appendChild(el('span', 'card-hint', '建议先停止消费者再批量发送，启动后观察高优先级先被消费'));
    }
    formEl.appendChild(actions);

    formEl.onsubmit = function (e) {
      e.preventDefault();
      handleSend(sendBtn);
    };
  }

  function collectSendBody(pattern) {
    var form = pattern.form || {};
    var body = { pattern: pattern.type };
    var payloadEl = $('f-payload');
    if (payloadEl) body.payload = payloadEl.value;
    if (form.showCount && $('f-count')) {
      var c = parseInt($('f-count').value, 10);
      body.count = clamp(isNaN(c) ? 1 : c, 1, 20);
    }
    if (form.showPriority && $('f-priority')) {
      var pr = parseInt($('f-priority').value, 10);
      body.priority = clamp(isNaN(pr) ? 5 : pr, 0, 10);
    }
    if (form.showDelay && $('f-delayMs')) {
      var dl = parseInt($('f-delayMs').value, 10);
      body.delayMs = Math.max(0, isNaN(dl) ? 3000 : dl);
    }
    if (form.showScenario && $('f-scenario')) body.scenario = $('f-scenario').value;
    if (form.showTrigger && $('f-trigger')) body.trigger = $('f-trigger').value;
    if ($('f-routingKey')) {
      var rk = $('f-routingKey').value.trim();
      if (rk) body.routingKey = rk;
    }
    return body;
  }

  function setBtnLoading(btn, loading, loadingText) {
    if (!btn) return;
    if (loading) {
      btn.dataset.originalText = btn.textContent;
      btn.classList.add('loading');
      btn.disabled = true;
      btn.textContent = loadingText || '处理中…';
    } else {
      btn.classList.remove('loading');
      btn.disabled = false;
      if (btn.dataset.originalText) btn.textContent = btn.dataset.originalText;
    }
  }

  function showRpcReply(data, fallbackMsg) {
    var box = $('rpcReply');
    var textEl = $('rpcReplyText');
    var content = '';
    if (data && data.reply != null && data.reply !== '') content = String(data.reply);
    else if (data && data.message) content = String(data.message);
    else if (fallbackMsg) content = fallbackMsg;
    if (!content) { box.classList.add('hidden'); return; }
    textEl.textContent = content;
    box.classList.remove('hidden');
  }

  function hideRpcReply() {
    var box = $('rpcReply');
    if (box) box.classList.add('hidden');
    var textEl = $('rpcReplyText');
    if (textEl) textEl.textContent = '';
  }

  function handleSend(btn) {
    var p = currentPattern();
    if (!p) return Promise.resolve();
    var body = collectSendBody(p);
    setBtnLoading(btn, true, '发送中…');
    return apiPost(API.messages, body).then(function (data) {
      var traces = (data && data.traceIds) || [];
      var traceText = traces.length ? ' · traceId: ' + traces.map(function (t) { return String(t).slice(0, 8); }).join(', ') : '';
      if (p.type === 'RPC' || (p.form && p.form.rpc)) {
        showRpcReply(data, data && data.message);
        toast('RPC 调用成功' + traceText, 'ok', 3600);
      } else {
        toast('发送成功' + traceText, 'ok');
      }
      return data;
    }).catch(function (err) {
      toast('发送失败：' + err.message, 'error', 4200);
    }).then(function (res) {
      setBtnLoading(btn, false);
      return res;
    });
  }

  function sendPriorityBatch(btn) {
    var p = currentPattern();
    if (!p) return;
    var payloadEl = $('f-payload');
    var basePayload = payloadEl && payloadEl.value ? payloadEl.value : 'priority-msg';
    var priorities = [1, 5, 9];
    setBtnLoading(btn, true, '批量发送中…');
    var chain = Promise.resolve();
    var totalTraces = [];
    priorities.forEach(function (pr) {
      chain = chain.then(function () {
        var body = {
          pattern: p.type,
          payload: basePayload + ' (priority=' + pr + ')',
          priority: pr,
          count: 2
        };
        return apiPost(API.messages, body).then(function (data) {
          if (data && data.traceIds) totalTraces = totalTraces.concat(data.traceIds);
        });
      }).then(function () { return new Promise(function (r) { setTimeout(r, 120); }); });
    });
    chain.then(function () {
      toast('已按优先级 1→5→9 各发送 2 条，共 ' + totalTraces.length + ' 条', 'ok', 3800);
    }).catch(function (err) {
      toast('批量发送失败：' + err.message, 'error', 4200);
    }).then(function () {
      setBtnLoading(btn, false);
    });
  }

  /* ---------------- 消费者控制 ---------------- */
  function setConsumerState(pattern, name, running) {
    if (!pattern || !name) return;
    if (!state.consumerRuntime[pattern]) state.consumerRuntime[pattern] = {};
    state.consumerRuntime[pattern][name] = !!running;
  }

  function collectConsumers(p) {
    var map = new Map(); // name -> running
    var runtime = state.consumerRuntime[p.type] || {};
    // 拓扑中声明的消费者
    p.nodes.forEach(function (n) {
      if (n.kind === 'consumer' && n.name) map.set(n.name, !!runtime[n.name]);
    });
    // /api/status 返回的消费者
    var statusList = (state.status && state.status.consumers) || [];
    statusList.forEach(function (c) {
      if (c && c.pattern === p.type && c.name) {
        map.set(c.name, c.running != null ? !!c.running : !!runtime[c.name]);
      }
    });
    // SSE 上报过的消费者
    Object.keys(runtime).forEach(function (name) {
      if (map.has(name)) map.set(name, !!runtime[name]);
    });
    return Array.from(map.entries()).map(function (entry) {
      return { name: entry[0], running: entry[1] };
    });
  }

  function renderConsumers() {
    var host = $('consumerList');
    var p = currentPattern();
    host.innerHTML = '';
    if (!p) return;
    var consumers = collectConsumers(p);
    var toggleAllBtn = $('toggleAllConsumers');
    if (!consumers.length) {
      host.appendChild(el('div', 'empty-tip', '当前模式没有可控制的消费者'));
      toggleAllBtn.disabled = true;
      toggleAllBtn.textContent = '全部停止';
      return;
    }
    consumers.forEach(function (c) {
      var key = p.type + '/' + c.name;
      var failed = state.consumerFailed[key];
      var row = el('div', 'consumer-row' + (c.running ? ' running' : '') + (failed ? ' failed' : ''));
      row.dataset.name = c.name;
      var main = el('div', 'consumer-main');
      main.appendChild(el('span', 'consumer-dot'));
      var info = el('div', 'consumer-info');
      info.appendChild(el('span', 'consumer-name', c.name));
      info.appendChild(el('span', 'consumer-state', failed ? failed : (c.running ? '运行中' : '已停止')));
      main.appendChild(info);
      row.appendChild(main);
      var btn = el('button', 'btn btn-sm ' + (c.running ? 'btn-danger' : 'btn-success'), c.running ? '停止' : '启动');
      btn.type = 'button';
      btn.dataset.action = c.running ? 'stop' : 'start';
      btn.addEventListener('click', function () {
        toggleConsumer(p, c.name, c.running ? 'stop' : 'start', btn);
      });
      row.appendChild(btn);
      host.appendChild(row);
    });

    var runningCount = consumers.filter(function (c) { return c.running; }).length;
    toggleAllBtn.disabled = false;
    toggleAllBtn.textContent = runningCount === consumers.length ? '全部停止' : (runningCount === 0 ? '全部启动' : '全部停止');
    toggleAllBtn.dataset.action = runningCount > 0 ? 'stop' : 'start';
  }

  function toggleConsumer(p, name, action, btn) {
    if (btn) { btn.disabled = true; }
    var key = p.type + '/' + name;
    delete state.consumerFailed[key];
    return apiPost(API.consumer(p.type, name, action), {}).then(function (data) {
      var running = data && data.running != null ? !!data.running : action === 'start';
      setConsumerState(p.type, name, running);
      toast('消费者 ' + name + (running ? ' 已启动' : ' 已停止'), 'ok', 2400);
    }).catch(function (err) {
      state.consumerFailed[key] = '操作失败：' + err.message;
      toast('操作失败：' + err.message, 'error', 4000);
    }).then(function () {
      renderConsumers();
    });
  }

  function toggleAllConsumers() {
    var p = currentPattern();
    if (!p) return;
    var btn = $('toggleAllConsumers');
    var action = btn.dataset.action || 'stop';
    var consumers = collectConsumers(p).filter(function (c) {
      return action === 'stop' ? c.running : !c.running;
    });
    if (!consumers.length) return;
    btn.disabled = true;
    var chain = Promise.resolve();
    var okCount = 0, failCount = 0;
    consumers.forEach(function (c) {
      chain = chain.then(function () {
        return apiPost(API.consumer(p.type, c.name, action), {}).then(function (data) {
          var running = data && data.running != null ? !!data.running : action === 'start';
          setConsumerState(p.type, c.name, running);
          delete state.consumerFailed[p.type + '/' + c.name];
          okCount++;
        }).catch(function (err) {
          state.consumerFailed[p.type + '/' + c.name] = '操作失败：' + err.message;
          failCount++;
        });
      });
    });
    chain.then(function () {
      if (failCount) toast('已完成 ' + okCount + ' 个，失败 ' + failCount + ' 个', 'error', 4000);
      else toast((action === 'start' ? '已启动 ' : '已停止 ') + okCount + ' 个消费者', 'ok', 2800);
      renderConsumers();
    });
  }

  /* ---------------- 队列状态 ---------------- */
  function renderQueues() {
    var host = $('queueList');
    var p = currentPattern();
    if (!p) return;
    var queueNames = p.nodes.filter(function (n) { return n.kind === 'queue' && n.name; }).map(function (n) { return n.name; });
    var allQueues = (state.status && state.status.queues) || [];
    var list = allQueues.filter(function (q) { return queueNames.indexOf(q.name) !== -1; });
    if (!queueNames.length) list = allQueues.slice();
    if (!list.length && queueNames.length) {
      list = queueNames.map(function (name) { return { name: name, ready: null, unacked: null, consumers: null }; });
    }
    if (!list.length) {
      host.innerHTML = '';
      state.queueDom = { key: null, map: new Map() };
      host.appendChild(el('div', 'empty-tip', '暂无队列数据'));
      return;
    }

    var key = list.map(function (q) { return q.name; }).join('|');
    if (state.queueDom.key !== key) {
      host.innerHTML = '';
      var map = new Map();
      list.forEach(function (q) {
        var card = el('div', 'queue-card');
        var nameEl = el('div', 'queue-name', q.name);
        nameEl.title = q.name;
        card.appendChild(nameEl);
        var stats = el('div', 'queue-stats');
        var els = {};
        [['ready', 'Ready'], ['unacked', 'Unacked'], ['consumers', 'Consumers']].forEach(function (m) {
          var cell = el('div', 'qstat');
          cell.dataset.metric = m[0];
          cell.appendChild(el('span', 'qstat-label', m[1]));
          var val = el('span', 'qstat-value', '—');
          cell.appendChild(val);
          stats.appendChild(cell);
          els[m[0]] = val;
        });
        card.appendChild(stats);
        host.appendChild(card);
        map.set(q.name, { root: card, els: els, last: {} });
      });
      state.queueDom = { key: key, map: map };
    }

    list.forEach(function (q) {
      var entry = state.queueDom.map.get(q.name);
      if (!entry) return;
      ['ready', 'unacked', 'consumers'].forEach(function (metric) {
        var valEl = entry.els[metric];
        if (!valEl) return;
        var value = q[metric];
        var text = value == null ? '—' : String(value);
        if (valEl.textContent === text) return;
        valEl.textContent = text;
        valEl.classList.toggle('nonzero', value != null && Number(value) > 0);
        var prev = entry.last[metric];
        if (prev != null && value != null && Number(prev) !== Number(value)) {
          valEl.classList.remove('flash-up', 'flash-down');
          void valEl.offsetWidth;
          valEl.classList.add(Number(value) > Number(prev) ? 'flash-up' : 'flash-down');
        }
        entry.last[metric] = value;
      });
    });
  }

  function pollStatus() {
    if (state.polling) return Promise.resolve();
    state.polling = true;
    return apiGet(API.status).then(function (data) {
      state.polling = false;
      if (!data) return;
      state.status = data;
      (data.consumers || []).forEach(function (c) {
        if (c && c.pattern && c.name) setConsumerState(c.pattern, c.name, c.running);
      });
      renderQueues();
      renderConsumers();
    }).catch(function () {
      state.polling = false;
    });
  }

  /* ---------------- 事件流 ---------------- */
  function eventKey(ev) {
    return [ev.type, ev.traceId || '', ev.timestamp || '', ev.pattern || '', ev.queue || '',
      ev.consumerName || '', ev.fromQueue || '', ev.ack == null ? '' : ev.ack, ev.detail || '', ev.payload || ''].join('|');
  }

  function eventPassesFilter(ev) {
    if (state.eventFilter === 'all') return true;
    if (!ev.pattern) return true;
    return ev.pattern === state.currentType;
  }

  function eventTypeClass(ev) {
    if (ev.type === 'confirmed') return ev.ack === false ? 'type-confirmed-nack' : 'type-confirmed-ok';
    if (TYPE_TEXT[ev.type]) return 'type-' + ev.type;
    return 'type-other';
  }

  function eventSummary(ev) {
    var parts = [];
    switch (ev.type) {
      case 'produced':
        parts.push('交换机=' + (ev.exchange === '' || ev.exchange == null ? '默认' : ev.exchange));
        if (ev.routingKey) parts.push('routingKey=' + ev.routingKey);
        parts.push('目标队列=' + ((ev.queues && ev.queues.length) ? ev.queues.join(', ') : '无'));
        if (ev.payload) parts.push('payload=' + ev.payload);
        break;
      case 'consumed':
        parts.push('队列=' + (ev.queue || '-'));
        parts.push('消费者=' + (ev.consumerName || '-'));
        parts.push('耗时=' + (ev.durationMs != null ? ev.durationMs + 'ms' : '-'));
        if (ev.payload) parts.push('payload=' + ev.payload);
        break;
      case 'nacked':
        parts.push('队列=' + (ev.queue || '-'));
        parts.push('消费者=' + (ev.consumerName || '-'));
        parts.push(ev.detail || '消费被拒绝');
        break;
      case 'deadLettered':
        parts.push('来源=' + (ev.fromQueue || '-'));
        parts.push('DLX=' + (ev.dlx || '-'));
        parts.push('DLQ=' + (ev.dlq || '-'));
        if (ev.detail) parts.push(ev.detail);
        break;
      case 'delayed':
        parts.push('队列=' + (ev.queue || '-'));
        parts.push('延迟=' + formatDelay(ev.delayMs));
        if (ev.detail) parts.push(ev.detail);
        break;
      case 'confirmed':
        parts.push('ack=' + (ev.ack === false ? 'false (nack)' : 'true'));
        if (ev.detail) parts.push(ev.detail);
        break;
      case 'returned':
        parts.push('交换机=' + (ev.exchange === '' || ev.exchange == null ? '默认' : ev.exchange));
        if (ev.routingKey) parts.push('routingKey=' + ev.routingKey);
        parts.push(ev.detail || '消息无法路由被退回');
        break;
      case 'rpcReply':
        parts.push(ev.detail || '收到 RPC 响应');
        break;
      case 'consumerState':
        parts.push('消费者=' + (ev.consumerName || '-'));
        parts.push(ev.running ? '已启动' : '已停止');
        break;
      default:
        parts.push(ev.detail || ev.payload || '');
    }
    return parts.filter(Boolean).join(' · ');
  }

  function buildEventItem(ev) {
    var item = el('div', 'event-item');
    item.dataset.trace = ev.traceId || '';
    item.dataset.pattern = ev.pattern || '';
    item.title = '点击可按 traceId 高亮相关事件';
    item.appendChild(el('span', 'event-time', formatTime(ev.timestamp)));
    item.appendChild(el('span', 'event-type ' + eventTypeClass(ev), ev.type || 'event'));
    var meta = el('span', 'event-meta');
    var traceEl = el('span', 'event-trace', ev.traceId ? String(ev.traceId).slice(0, 8) : '-');
    traceEl.title = ev.traceId ? 'traceId: ' + ev.traceId : '无 traceId';
    meta.appendChild(traceEl);
    var patternEl = el('span', 'event-pattern', ev.pattern || '-');
    patternEl.title = ev.pattern || '';
    meta.appendChild(patternEl);
    item.appendChild(meta);
    item.appendChild(el('span', 'event-summary', eventSummary(ev)));
    var toggleTrace = function () {
      if (!ev.traceId) return;
      state.selectedTrace = state.selectedTrace === ev.traceId ? null : ev.traceId;
      applyTraceHighlight();
    };
    item.setAttribute('role', 'button');
    item.tabIndex = 0;
    item.addEventListener('click', toggleTrace);
    item.addEventListener('keydown', function (e) {
      if (e.key === 'Enter' || e.key === ' ') {
        e.preventDefault();
        toggleTrace();
      }
    });
    return item;
  }

  function applyTraceHighlight() {
    var list = $('eventList');
    var activeSet = false;
    Array.prototype.forEach.call(list.children, function (item) {
      var match = !!state.selectedTrace && item.dataset.trace === state.selectedTrace;
      item.classList.toggle('trace-match', match);
      item.classList.toggle('trace-active', match && !activeSet);
      if (match) activeSet = true;
    });
  }

  function pushEvent(ev, animate) {
    var key = eventKey(ev);
    if (state.eventKeys.has(key)) return false;
    state.eventKeys.add(key);
    state.events.unshift(ev);
    while (state.events.length > 200) {
      var dropped = state.events.pop();
      state.eventKeys.delete(eventKey(dropped));
    }
    if (eventPassesFilter(ev)) {
      var list = $('eventList');
      var tip = list.querySelector('.empty-tip');
      if (tip) tip.remove();
      var item = buildEventItem(ev);
      if (animate) item.classList.add('slide-in');
      if (state.selectedTrace && ev.traceId === state.selectedTrace) item.classList.add('trace-match');
      list.insertBefore(item, list.firstChild);
      while (list.children.length > 200) list.removeChild(list.lastChild);
    }
    return true;
  }

  function renderEvents() {
    var list = $('eventList');
    list.innerHTML = '';
    var count = 0;
    for (var i = 0; i < state.events.length && count < 200; i++) {
      var ev = state.events[i];
      if (!eventPassesFilter(ev)) continue;
      var item = buildEventItem(ev);
      if (state.selectedTrace && ev.traceId === state.selectedTrace) item.classList.add('trace-match');
      list.appendChild(item);
      count++;
    }
    if (!count) {
      var tip = el('div', 'empty-tip', state.eventFilter === 'current'
        ? '当前模式暂无事件，发送一条消息试试'
        : '暂无事件');
      list.appendChild(tip);
    }
  }

  function animateEventIfNeeded(ev) {
    if (!ev.pattern || ev.pattern !== state.currentType) return;
    animateEvent(ev);
  }

  function handleEvent(ev) {
    if (!ev || !ev.type) return;
    if (ev.timestamp == null) ev.timestamp = nowMs();
    if (ev.type === 'consumerState') {
      if (ev.pattern && ev.consumerName) {
        setConsumerState(ev.pattern, ev.consumerName, !!ev.running);
        delete state.consumerFailed[ev.pattern + '/' + ev.consumerName];
        if (ev.pattern === state.currentType) renderConsumers();
      }
    }
    var fresh = (nowMs() - Number(ev.timestamp)) < 4000;
    var added = pushEvent(ev, fresh);
    if (!added || !fresh) return;
    animateEventIfNeeded(ev);
  }

  /* ---------------- SSE ---------------- */
  var eventSource = null;

  function setConnStatus(kind) {
    var box = $('connStatus');
    var text = $('connText');
    box.classList.remove('conn-connected', 'conn-connecting', 'conn-reconnecting');
    if (kind === 'connected') {
      box.classList.add('conn-connected');
      text.textContent = '已连接';
    } else if (kind === 'reconnecting') {
      box.classList.add('conn-reconnecting');
      text.textContent = '重连中…';
    } else {
      box.classList.add('conn-connecting');
      text.textContent = '连接中…';
    }
  }

  function connectSSE() {
    if (eventSource) {
      try { eventSource.close(); } catch (e) { /* ignore */ }
      eventSource = null;
    }
    if (typeof EventSource === 'undefined') {
      setConnStatus('reconnecting');
      return;
    }
    setConnStatus('connecting');
    eventSource = new EventSource(API.events);
    eventSource.onopen = function () { setConnStatus('connected'); };
    eventSource.onerror = function () {
      // EventSource 会自动重连；CLOSED 时手动重建
      if (eventSource && eventSource.readyState === 2) {
        setConnStatus('reconnecting');
        setTimeout(connectSSE, 3000);
      } else {
        setConnStatus('reconnecting');
      }
    };
    eventSource.addEventListener('message-event', function (e) {
      var ev = null;
      try { ev = JSON.parse(e.data); } catch (err) { return; }
      handleEvent(ev);
    });
  }

  /* ---------------- 静态事件绑定 & 启动 ---------------- */
  var resizeHandler = debounce(function () { relayout(); }, 120);

  function bindStaticEvents() {
    $('retryTopology').addEventListener('click', function () { loadTopology(); });

    $('eventFilter').addEventListener('click', function (e) {
      var btn = e.target.closest ? e.target.closest('button[data-filter]') : null;
      if (!btn) return;
      var filter = btn.dataset.filter;
      if (filter === state.eventFilter) return;
      state.eventFilter = filter;
      Array.prototype.forEach.call($('eventFilter').children, function (b) {
        var active = b === btn;
        b.classList.toggle('active', active);
        b.setAttribute('aria-selected', active ? 'true' : 'false');
      });
      renderEvents();
    });

    $('clearEvents').addEventListener('click', function () {
      state.events = [];
      state.eventKeys.clear();
      state.selectedTrace = null;
      state.traceTiming.clear();
      renderEvents();
    });

    $('toggleAllConsumers').addEventListener('click', function () { toggleAllConsumers(); });

    window.addEventListener('resize', resizeHandler);

    if (typeof ResizeObserver !== 'undefined') {
      var lastWidth = 0;
      var ro = new ResizeObserver(function (entries) {
        var w = entries[0] && entries[0].contentRect ? entries[0].contentRect.width : 0;
        if (w && Math.abs(w - lastWidth) > 4) {
          lastWidth = w;
          resizeHandler();
        }
      });
      ro.observe($('stageScroll'));
    }
  }

  function init() {
    bindStaticEvents();
    loadTopology();
    connectSSE();
    pollStatus();
    state.statusTimer = setInterval(pollStatus, 2000);
  }

  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', init);
  } else {
    init();
  }
})();

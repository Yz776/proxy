/**
 * 🚀 ULTIMATE UNIVERSAL HYBRID PROXY (Bun & Node.js)
 * Fix: Wrapped in Async IIFE to support Node.js CommonJS & ESM natively.
 */

(async () => {
  const isBun = typeof Bun !== 'undefined';

  // Import crypto sekali di awal agar bisa dipakai di mana saja
  const { createHash } = await import('crypto');

  // ==========================================
  // 1. ANTI-CRASH & RUNTIME DETECTION
  // ==========================================
  process.on('uncaughtException', (err) => console.error(`[SAFE] Process survived: ${err.message}`));
  process.on('unhandledRejection', (err) => console.error(`[SAFE] Async survived: ${err?.message || err}`));

  let nodeHttp, nodeNet, WsServer;
  if (!isBun) {
    nodeHttp = (await import('http')).default;
    nodeNet = (await import('net')).default;
    try { 
      const ws = await import('ws'); 
      WsServer = ws.WebSocketServer; 
    } catch (e) {
      console.error("ERROR: Untuk Node.js, jalankan dulu: npm install ws"); 
      process.exit(1);
    }
  }

  const CONFIG = { httpPort: 11560, socksPort: 1080, host: '0.0.0.0' };

  // ==========================================
  // 2. ULTIMATE BYPASS ENGINE
  // ==========================================
  class BypassEngine {
    constructor() {
      this.cookieCache = new Map();
      this.sessionSeed = Math.random().toString(36).substring(2, 15);
      setInterval(() => this.cookieCache.clear(), 5 * 60 * 1000);
    }

    generateCanvasHash() {
      return createHash('sha256')
        .update(`Canvas_Simulator_${this.sessionSeed}_1440x900`)
        .digest('hex').substring(0, 16);
    }

    getFingerprint() {
      const fingerprints = [
        { ua: 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/121.0.0.0 Safari/537.36', sec: '"Not A(Brand";v="99", "Google Chrome";v="121", "Chromium";v="121"', plat: '"Windows"', mobile: '?0' },
        { ua: 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/121.0.0.0 Safari/537.36', sec: '"Not A(Brand";v="99", "Google Chrome";v="121", "Chromium";v="121"', plat: '"macOS"', mobile: '?0' },
        { ua: 'Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:122.0) Gecko/20100101 Firefox/122.0', sec: 'null', plat: '"Windows"', mobile: '?0' }
      ];
      return fingerprints[Math.floor(Math.random() * fingerprints.length)];
    }

    async preflightCookies(targetUrl) {
      const hostname = new URL(targetUrl).hostname;
      if (this.cookieCache.has(hostname)) return this.cookieCache.get(hostname);

      try {
        const fp = this.getFingerprint();
        const res = await fetch(targetUrl, {
          method: 'GET',
          headers: {
            'User-Agent': fp.ua,
            'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8',
            'Accept-Language': 'en-US,en;q=0.9',
            'Sec-Fetch-Dest': 'document', 'Sec-Fetch-Mode': 'navigate',
            'Sec-Fetch-Site': 'none', 'Sec-Fetch-User': '?1',
            'Upgrade-Insecure-Requests': '1'
          },
          redirect: 'manual'
        });

        const setCookie = res.headers.getSetCookie ? res.headers.getSetCookie() : [];
        const cookies = {};
        setCookie.forEach(c => {
          const [nameVal] = c.split(';');
          const [name, ...valueParts] = nameVal.split('=');
          cookies[name.trim()] = valueParts.join('=');
        });

        this.cookieCache.set(hostname, cookies);
        return cookies;
      } catch (e) {
        return {};
      }
    }

    async craftBypassHeaders(targetUrl, originalHeaders = {}) {
      if (targetUrl.includes('api.telegram.org') || targetUrl.includes('t.me')) {
        return { 'User-Agent': originalHeaders['user-agent'] || 'TelegramBot/1.0', 'Connection': 'keep-alive' };
      }

      const fp = this.getFingerprint();
      const cookies = await this.preflightCookies(targetUrl);
      const canvasHash = this.generateCanvasHash();

      const headers = {
        'User-Agent': fp.ua,
        'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8,application/signed-exchange;v=b3;q=0.7',
        'Accept-Language': 'en-US,en;q=0.9',
        'Accept-Encoding': 'gzip, deflate, br',
        'Connection': 'keep-alive',
        'Sec-Ch-Ua': fp.sec, 'Sec-Ch-Ua-Mobile': fp.mobile, 'Sec-Ch-Ua-Platform': fp.plat,
        'Sec-Fetch-Dest': 'document', 'Sec-Fetch-Mode': 'navigate',
        'Sec-Fetch-Site': 'none', 'Sec-Fetch-User': '?1',
        'Upgrade-Insecure-Requests': '1', 'Sec-Gpc': '1', 'Priority': 'u=0, i',
        'X-Canvas-Hash': canvasHash 
      };

      const cookieString = Object.entries(cookies).map(([k, v]) => `${k}=${v}`).join('; ');
      if (cookieString) headers['Cookie'] = cookieString;
      
      if (originalHeaders['cookie']) {
        headers['Cookie'] = headers['Cookie'] ? `${headers['Cookie']}; ${originalHeaders['cookie']}` : originalHeaders['cookie'];
      }

      return headers;
    }

    isChallengeResponse(status, html) {
      if (status === 403 || status === 503) return true;
      if (html && (html.includes('challenge-platform') || html.includes('cf-turnstile') || html.includes('Just a moment'))) return true;
      return false;
    }
  }

  const bypassEngine = new BypassEngine();

  // ==========================================
  // 3. LOW-LEVEL UTILITIES
  // ==========================================
  function tcpConnect(hostname, port, timeout = 5000) {
    return new Promise((resolve, reject) => {
      if (isBun) {
        Bun.connect({ hostname, port, timeout }).then(resolve).catch(reject);
      } else {
        const socket = nodeNet.connect(port, hostname, () => resolve(socket));
        socket.setTimeout(timeout, () => { socket.destroy(); reject(new Error('Timeout')); });
        socket.on('error', reject);
      }
    });
  }

  function bridgeSockets(client, upstream) {
    client.on('error', () => upstream.destroy());
    upstream.on('error', () => client.destroy());
    client.on('close', () => upstream.destroy());
    upstream.on('close', () => client.destroy());
    client.pipe(upstream);
    upstream.pipe(client);
  }

  // ==========================================
  // 4. SOCKS5 STATE MACHINE
  // ==========================================
  function handleSocks5Socket(socket) {
    let state = 'VERSION', buffer = Buffer.alloc(0);

    socket.on('data', async (chunk) => {
      buffer = Buffer.concat([buffer, chunk]);

      if (state === 'VERSION' && buffer.length >= 3) {
        if (buffer[0] === 0x05 && buffer[2] === 0x00) {
          socket.write(Buffer.from([0x05, 0x00]));
          buffer = buffer.subarray(3);
          state = 'REQUEST';
        } else { socket.destroy(); return; }
      }

      if (state === 'REQUEST') {
        if (buffer.length < 4 || buffer[0] !== 0x05 || buffer[1] !== 0x01) return;
        const atyp = buffer[3];
        let host = '', port = 0, headerLen = 0;

        if (atyp === 0x01 && buffer.length >= 10) {
          host = `${buffer[4]}.${buffer[5]}.${buffer[6]}.${buffer[7]}`;
          port = (buffer[8] << 8) + buffer[9];
          headerLen = 10;
        } else if (atyp === 0x03) {
          const len = buffer[4];
          if (buffer.length < 5 + len + 2) return;
          host = buffer.subarray(5, 5 + len).toString('utf-8');
          port = (buffer[5 + len] << 8) + buffer[5 + len + 1];
          headerLen = 5 + len + 2;
        } else { socket.destroy(); return; }

        const earlyData = buffer.subarray(headerLen);
        buffer = Buffer.alloc(0);
        state = 'TUNNEL';

        try {
          const upstream = await tcpConnect(host, port);
          socket.write(Buffer.from([0x05, 0x00, 0x00, 0x01, 0,0,0,0, 0,0]));
          if (earlyData.length > 0) upstream.write(earlyData);
          bridgeSockets(socket, upstream);
        } catch (err) {
          socket.end(Buffer.from([0x05, 0x05, 0x00, 0x01, 0,0,0,0, 0,0]));
        }
      }
    });
    socket.on('error', () => {});
  }

  // ==========================================
  // 5. HTTP/HTTPS PROXY HANDLER
  // ==========================================
  async function handleHttpProxy(req, res, targetUrlStr, retryCount = 0) {
    const headers = await bypassEngine.craftBypassHeaders(targetUrlStr, req.headers || {});
    delete headers['host'];

    try {
      const response = await fetch(targetUrlStr, {
        method: req.method,
        headers: headers,
        body: (req.method !== 'GET' && req.method !== 'HEAD') ? req.body : undefined,
        redirect: 'follow',
        signal: AbortSignal.timeout(10000)
      });

      const contentType = response.headers.get('content-type') || '';
      if (contentType.includes('text/html') && response.status === 403 && retryCount < 2) {
        const html = await response.text();
        if (bypassEngine.isChallengeResponse(response.status, html)) {
          console.log(`[BY PASS] Challenge detected at ${targetUrlStr}. Flushing cache & retrying...`);
          const hostname = new URL(targetUrlStr).hostname;
          bypassEngine.cookieCache.delete(hostname);
          return handleHttpProxy(req, res, targetUrlStr, retryCount + 1);
        }
        if (isBun) return new Response(html, { status: 403, headers: { 'Content-Type': 'text/html' } });
        res.writeHead(403, { 'Content-Type': 'text/html' });
        return res.end(html);
      }

      if (isBun) {
        const resHeaders = new Headers(response.headers);
        resHeaders.delete('content-encoding');
        return new Response(response.body, { status: response.status, headers: resHeaders });
      } else {
        const resHeaders = {};
        for (const [k, v] of response.headers) { if (k !== 'content-encoding') resHeaders[k] = v; }
        res.writeHead(response.status, resHeaders);
        if (response.body) {
          const reader = response.body.getReader();
          while (true) { const { done, value } = await reader.read(); if (done) break; res.write(value); }
        }
        res.end();
      }
    } catch (err) {
      if (isBun) return new Response('Proxy Timeout', { status: 504 });
      if (!res.headersSent) res.writeHead(504);
      res.end('Proxy Timeout');
    }
  }

  async function handleHttpsTunnel(clientSocket, head, targetHost, targetPort) {
    try {
      const upstream = await tcpConnect(targetHost, targetPort);
      clientSocket.write('HTTP/1.1 200 Connection Established\r\n\r\n');
      if (head && head.length > 0) upstream.write(head);
      bridgeSockets(clientSocket, upstream);
    } catch (err) {
      clientSocket.end('HTTP/1.1 502 Bad Gateway\r\n\r\n');
    }
  }

  // ==========================================
  // 6. WEBSOCKET TUNNELING
  // ==========================================
  function handleWebSocketUpgrade(ws, targetUrl) {
    try {
      const upstream = new WebSocket(targetUrl);
      upstream.onmessage = (msg) => { if (ws.readyState === 1) ws.send(msg.data); };
      upstream.onclose = (e) => ws.close(e.code, e.reason);
      upstream.onerror = () => ws.close(1001, 'Upstream WS Error');

      ws.onmessage = (msg) => { if (upstream.readyState === 1) upstream.send(msg.data); };
      ws.onclose = (e) => { if (upstream.readyState === 1) upstream.close(e.code, e.reason); };
    } catch (e) { ws.close(1002, 'Invalid Target'); }
  }

  // ==========================================
  // 7. SERVER INITIALIZATION
  // ==========================================
  if (isBun) {
    Bun.serve({
      port: CONFIG.httpPort, hostname: CONFIG.host,
      fetch(req, server) {
        const url = new URL(req.url);
        if (url.pathname.startsWith('/ws://') || url.pathname.startsWith('/wss://')) {
          const tUrl = url.pathname.replace(/^\/(wss|ws):/, '$1:') + url.search;
          if (server.upgrade(req, { data: { url: tUrl } })) return;
          return new Response("WS Failed", { status: 500 });
        }
        if (url.protocol === 'http:' || url.protocol === 'https:') {
          return handleHttpProxy(req, null, url.toString());
        }
        return new Response(`🛡️ ULTIMATE PROXY (BUN)\nHTTP/S: ${CONFIG.httpPort}\nSOCKS5: ${CONFIG.socksPort}\nBypass: Active`);
      },
      websocket: { open: (ws) => handleWebSocketUpgrade(ws, ws.data.url) },
      upgrade(req, socket, head) {
        if (req.headers['upgrade'] === 'websocket') return;
        if (req.method === 'CONNECT') {
          const [host, port] = req.url.split(':');
          handleHttpsTunnel(socket, head, host, parseInt(port || '443'));
        }
      }
    });
    Bun.serve({ port: CONFIG.socksPort, hostname: CONFIG.host, fetch: () => new Response(""), socket: handleSocks5Socket });

  } else {
    const httpServer = nodeHttp.createServer(async (req, res) => {
      if (req.url.startsWith('http://') || req.url.startsWith('https://')) {
        await handleHttpProxy(req, res, req.url);
      } else {
        res.writeHead(200, {'Content-Type': 'text/plain'});
        res.end(`🛡️ ULTIMATE PROXY (NODE)\nHTTP/S: ${CONFIG.httpPort}\nSOCKS5: ${CONFIG.socksPort}\nBypass: Active`);
      }
    });

    httpServer.on('connect', (req, clientSocket, head) => {
      const [host, port] = req.url.split(':');
      handleHttpsTunnel(clientSocket, head, host, parseInt(port || '443'));
    });

    const wss = new WsServer({ noServer: true });
    httpServer.on('upgrade', (req, socket, head) => {
      if (req.url.startsWith('/ws://') || req.url.startsWith('/wss://')) {
        const tUrl = req.url.replace(/^\/(wss|ws):/, '$1:');
        wss.handleUpgrade(req, socket, head, (ws) => handleWebSocketUpgrade(ws, tUrl));
      }
    });

    httpServer.listen(CONFIG.httpPort, CONFIG.host, () => console.log(`[NODE] HTTP Proxy on ${CONFIG.httpPort}`));
    const socksServer = nodeNet.createServer(handleSocks5Socket);
    socksServer.listen(CONFIG.socksPort, CONFIG.host, () => console.log(`[NODE] SOCKS5 on ${CONFIG.socksPort}`));
  }

  console.log(`
╔═══════════════════════════════════════════════╗
║   🛡️  ULTIMATE BYPASS PROXY SERVER          ║
╠═══════════════════════════════════════════════╣
║ Runtime  : ${isBun ? 'BUN (Ultra Fast)' : 'NODE.JS (Universal)'}       
║ HTTP/S   : http://${CONFIG.host}:${CONFIG.httpPort}              
║ SOCKS5   : socks5://${CONFIG.host}:${CONFIG.socksPort}            
║ Features : CF Bypass, Auto-Retry, Anti-Crash
╚═══════════════════════════════════════════════╝
  `);

})(); // Penutup Async IIFE
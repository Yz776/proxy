// ULTIMATE UNIVERSAL HYBRID PROXY — native Go port (stdlib only).
// HTTP(S) forward proxy with bypass engine, CONNECT tunneling, SOCKS5
// server, and WebSocket tunneling. Tuned for high concurrency:
// shared connection pooling, global concurrency limit, TCP keepalive,
// panic guards, and graceful shutdown.
package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// cookieTTL: how long a cached cookie jar is considered fresh. Preflight
// refresh happens in the background so requests are never blocked by it.
// soReusePort is SO_REUSEPORT on Linux (golang.org/x/sys not available:
// stdlib only). 0xf on amd64/arm64/arm/x86 Linux.
const soReusePort = 0xf

const cookieTTL = 60 * time.Second

type Config struct {
	HTTPPort    int
	SocksPort   int
	Host        string
	MaxConns    int           // max concurrent tunneled/proxied connections
	Workers     int           // accept loops (SO_REUSEPORT) for scaling
	DialTimeout time.Duration // outbound connect timeout
	ReqTimeout  time.Duration // upstream request timeout
	IdleTimeout time.Duration // idle pooled-connection timeout
}

func envInt(name string, def int) int {
	if v := os.Getenv(name); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return def
}

func envDur(name string, def time.Duration) time.Duration {
	if v := os.Getenv(name); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			return d
		}
	}
	return def
}

func loadConfig() Config {
	host := os.Getenv("PROXY_HOST")
	if host == "" {
		host = "0.0.0.0"
	}
	cfg := Config{
		HTTPPort:    envInt("PROXY_HTTP_PORT", 28703),
		SocksPort:   envInt("PROXY_SOCKS_PORT", 1080),
		Host:        host,
		MaxConns:    envInt("PROXY_MAX_CONNS", 8192),
		Workers:     envInt("PROXY_WORKERS", 0), // 0 = GOMAXPROCS
		DialTimeout: envDur("PROXY_DIAL_TIMEOUT", 10*time.Second),
		ReqTimeout:  envDur("PROXY_REQ_TIMEOUT", 15*time.Second),
		IdleTimeout: envDur("PROXY_IDLE_TIMEOUT", 90*time.Second),
	}
	if cfg.Workers <= 0 {
		cfg.Workers = runtime.GOMAXPROCS(0)
	}
	if cfg.Workers > 64 {
		cfg.Workers = 64
	}
	return cfg
}

// ============================================================
// Lightweight stats (atomics, no locks) exposed on /metrics
// ============================================================

type metrics struct {
	httpReq  atomic.Uint64
	httpBad  atomic.Uint64
	tunnels  atomic.Uint64
	socksReq atomic.Uint64
	bytesUp  atomic.Uint64 // bytes forwarded upstream (bodies)
	bytesDn  atomic.Uint64 // bytes delivered to clients
	errors   atomic.Uint64
}

var stats = &metrics{}

func (s *metrics) snapshot() string {
	return fmt.Sprintf("# proxy stats\n"+
		"proxy_http_requests %d\n"+
		"proxy_http_bad %d\n"+
		"proxy_tunnels %d\n"+
		"proxy_socks_requests %d\n"+
		"proxy_bytes_upstream %d\n"+
		"proxy_bytes_client %d\n"+
		"proxy_errors %d\n",
		s.httpReq.Load(), s.httpBad.Load(), s.tunnels.Load(), s.socksReq.Load(),
		s.bytesUp.Load(), s.bytesDn.Load(), s.errors.Load())
}

// runtimeStats adds goroutines + heap stats to the /metrics payload.
func runtimeStats() string {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return fmt.Sprintf("proxy_goroutines %d\nproxy_heap_alloc_mb %d\nproxy_heap_sys_mb %d\nproxy_gc_cycles %d\n",
		runtime.NumGoroutine(), m.Alloc/1024/1024, m.Sys/1024/1024, m.NumGC)
}

func main() {
	log.SetFlags(log.LstdFlags)
	cfg := loadConfig()

	engine := newBypassEngine()
	transport := newSharedTransport(cfg)
	limiter := newConnLimiter(cfg.MaxConns)
	proxy := &httpProxy{engine: engine, transport: transport, limiter: limiter, cfg: cfg}

	// Plain handler (not ServeMux): mux canonicalizes CONNECT's authority-form
	// URI (host:port) as a path and returns 404 before we can tunnel.
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if rec := recover(); rec != nil {
				log.Printf("[SAFE] http handler panic survived: %v", rec)
				stats.errors.Add(1)
			}
		}()
		if r.URL.Path == "/metrics" {
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			fmt.Fprint(w, stats.snapshot())
			fmt.Fprint(w, runtimeStats())
			return
		}
		stats.httpReq.Add(1)
		sw := &statsResponseWriter{ResponseWriter: w}
		defer func() { stats.bytesDn.Add(sw.bytes.Load()) }()
		switch {
		case r.Method == http.MethodConnect:
			handleHTTPSTunnel(sw, r, limiter, cfg)
		case strings.HasPrefix(r.URL.Path, "/ws://") || strings.HasPrefix(r.URL.Path, "/wss://"):
			tURL := strings.TrimPrefix(r.URL.Path, "/") + r.URL.RawQuery
			handleWebSocketTunnel(sw, r, tURL, limiter, cfg)
		case r.URL.IsAbs():
			proxy.handle(sw, r, r.URL.String(), 0)
		default:
			fmt.Fprintf(w, "🛡️ ULTIMATE PROXY (GO)\nHTTP/S: %d\nSOCKS5: %d\nBypass: Active\nConns: up to %d\nWorkers: %d\n", cfg.HTTPPort, cfg.SocksPort, cfg.MaxConns, cfg.Workers)
		}
	})

	httpServer := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 30 * time.Second,
		IdleTimeout:       cfg.IdleTimeout,
		MaxHeaderBytes:    1 << 16,
		ErrorLog:          log.New(os.Stderr, "[HTTP] ", log.LstdFlags),
	}

	// SO_REUSEPORT: one listener per worker, each with its own accept loop,
	// spreading connection setup (and accept syscall load) across cores.
	httpLn, err := listenMulti("tcp", fmt.Sprintf("%s:%d", cfg.Host, cfg.HTTPPort), cfg.Workers)
	if err != nil {
		log.Fatalf("[SAFE] http listen: %v", err)
	}
	httpServers := make([]*http.Server, len(httpLn))
	for i, ln := range httpLn {
		httpServers[i] = httpServer
		go func(l net.Listener, srv *http.Server) {
			if err := srv.Serve(l); err != nil && !errors.Is(err, http.ErrServerClosed) {
				log.Printf("[SAFE] http serve: %v", err)
			}
		}(ln, httpServer)
	}
	log.Printf("[GO] HTTP Proxy on %d (%d workers, SO_REUSEPORT=%v)", cfg.HTTPPort, len(httpLn), len(httpLn) > 1)

	socksAddr := fmt.Sprintf("%s:%d", cfg.Host, cfg.SocksPort)
	socksLn, err := listenMulti("tcp", socksAddr, cfg.Workers)
	if err != nil {
		log.Fatalf("[SAFE] socks listen: %v", err)
	}
	socksDone := make(chan struct{})
	go func() {
		defer close(socksDone)
		log.Printf("[GO] SOCKS5 on %d (%d workers)", cfg.SocksPort, len(socksLn))
		var wg sync.WaitGroup
		for _, ln := range socksLn {
			wg.Add(1)
			go func(l net.Listener) {
				defer wg.Done()
				for {
					conn, err := l.Accept()
					if err != nil {
						// Accept failing usually means we're shutting down.
						return
					}
					if !limiter.acquire() {
						conn.Close() // shed load instead of falling over
						continue
					}
					go func(c net.Conn) {
						defer limiter.release()
						handleSocks5Conn(c, cfg)
					}(conn)
				}
			}(ln)
		}
		wg.Wait()
	}()

	log.Printf(`
╔═══════════════════════════════════════════════╗
║   🛡️  ULTIMATE BYPASS PROXY SERVER            ║
╠═══════════════════════════════════════════════╣
║ Runtime  : GO (Native, stdlib only)           ║
║ HTTP/S   : http://%s:%d               ║
║ SOCKS5   : socks5://%s:%d             ║
║ Features : CF Bypass, Auto-Retry, Anti-Crash  ║
║ Stability: pooling, keepalive, load limit     ║
╚═══════════════════════════════════════════════╝`, cfg.Host, cfg.HTTPPort, cfg.Host, cfg.SocksPort)

	// Graceful shutdown on SIGINT/SIGTERM.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	log.Println("[GO] Shutting down gracefully...")
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	httpServer.Shutdown(ctx)
	for _, ln := range socksLn {
		ln.Close()
	}
	select {
	case <-socksDone:
	case <-ctx.Done():
	}
	log.Println("[GO] Bye.")
}

// ============================================================
// Connection limiter: bounded concurrency so heavy traffic sheds
// load with a clean error instead of exhausting fds/memory.
// ============================================================

type connLimiter struct {
	sem chan struct{}
}

func newConnLimiter(max int) *connLimiter {
	if max < 1 {
		max = 1
	}
	return &connLimiter{sem: make(chan struct{}, max)}
}

func (l *connLimiter) acquire() bool {
	select {
	case l.sem <- struct{}{}:
		return true
	default:
		return false
	}
}

func (l *connLimiter) release() {
	select {
	case <-l.sem:
	default:
	}
}

// listenMulti opens `workers` TCP listeners on addr, ideally with
// SO_REUSEPORT so the kernel load-balances accepts across them. Falls
// back to a single plain listener if the platform doesn't support it.
func listenMulti(network, addr string, workers int) ([]net.Listener, error) {
	workers = maxInt(workers, 1)
	if workers == 1 || !supportsReusePort() {
		ln, err := net.Listen(network, addr)
		if err != nil {
			return nil, err
		}
		return []net.Listener{ln}, nil
	}
	lns := make([]net.Listener, 0, workers)
	lc := net.ListenConfig{Control: reuseportControl}
	for i := 0; i < workers; i++ {
		ln, err := lc.Listen(context.Background(), network, addr)
		if err != nil {
			// Clean up already-open listeners and fall back.
			for _, l := range lns {
				l.Close()
			}
			l2, err2 := net.Listen(network, addr)
			if err2 != nil {
				return nil, err
			}
			return []net.Listener{l2}, nil
		}
		lns = append(lns, ln)
	}
	return lns, nil
}

func supportsReusePort() bool {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return false
	}
	defer l.Close()
	tl, ok := l.(*net.TCPListener)
	if !ok {
		return false
	}
	rc, err := tl.SyscallConn()
	if err != nil {
		return false
	}
	okSupport := false
	_ = rc.Control(func(fd uintptr) {
		okSupport = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, soReusePort, 1) == nil
	})
	return okSupport
}

func reuseportControl(network, address string, c syscall.RawConn) error {
	var serr error
	if err := c.Control(func(fd uintptr) {
		serr = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, soReusePort, 1)
	}); err != nil {
		return err
	}
	return serr
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

// statsResponseWriter counts bytes while keeping http.ResponseWriter
// semantics (Flusher/Hijacker) intact for tunneling paths.
type statsResponseWriter struct {
	http.ResponseWriter
	bytes atomic.Uint64
}

func (w *statsResponseWriter) Write(p []byte) (int, error) {
	n, err := w.ResponseWriter.Write(p)
	w.bytes.Add(uint64(n))
	return n, err
}

func (w *statsResponseWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (w *statsResponseWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	h, ok := w.ResponseWriter.(http.Hijacker)
	if !ok {
		return nil, nil, fmt.Errorf("hijacking unsupported")
	}
	return h.Hijack()
}

// httpProxyClient returns the shared *http.Client used for every proxied
// request; transport connection pooling does the heavy lifting and the
// client itself is cheap to share, so we build it once.
func (p *httpProxy) client() *http.Client {
	if p.clients != nil {
		return p.clients
	}
	c := &http.Client{
		Transport: p.transport,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 10 {
				return http.ErrUseLastResponse
			}
			return nil
		},
	}
	p.clients = c
	return c
}

// ============================================================
// Shared transport: one pooled client for all upstream requests,
// so keep-alive connections are reused across proxied requests
// instead of dialing fresh per request (huge win under load).
// ============================================================

func newSharedTransport(cfg Config) *http.Transport {
	t := &http.Transport{
		Proxy: nil, // direct egress
		DialContext: (&net.Dialer{
			Timeout:       cfg.DialTimeout,
			KeepAlive:     30 * time.Second,
			FallbackDelay: 200 * time.Millisecond, // happy eyeballs: v4/v6 race
			DualStack:     true,
		}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          2048,
		MaxIdleConnsPerHost:   256,
		IdleConnTimeout:       cfg.IdleTimeout,
		TLSHandshakeTimeout:   cfg.DialTimeout,
		ExpectContinueTimeout: 1 * time.Second,
		ResponseHeaderTimeout: cfg.ReqTimeout,
		ReadBufferSize:        64 * 1024,
		WriteBufferSize:       64 * 1024,
	}
	return t
}

// ============================================================
// Bypass engine
// ============================================================

type fingerprint struct {
	ua     string
	sec    string
	plat   string
	mobile string
}

var fingerprints = []fingerprint{
	{ua: "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/121.0.0.0 Safari/537.36",
		sec: `"Not A(Brand";v="99", "Google Chrome";v="121", "Chromium";v="121"`, plat: `"Windows"`, mobile: "?0"},
	{ua: "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/121.0.0.0 Safari/537.36",
		sec: `"Not A(Brand";v="99", "Google Chrome";v="121", "Chromium";v="121"`, plat: `"macOS"`, mobile: "?0"},
	{ua: "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:122.0) Gecko/20100101 Firefox/122.0",
		sec: "null", plat: `"Windows"`, mobile: "?0"},
}

type cookieEntry struct {
	val       string
	fetchedAt time.Time
}

type bypassEngine struct {
	mu          sync.Mutex
	cookieCache map[string]*cookieEntry
	inflight    map[string]*preflightCall // singleflight per hostname
	sessionSeed string
}

type preflightCall struct {
	done chan struct{}
}

func newBypassEngine() *bypassEngine {
	seed := make([]byte, 8)
	_, _ = rand.Read(seed)
	e := &bypassEngine{
		cookieCache: make(map[string]*cookieEntry),
		inflight:    make(map[string]*preflightCall),
		sessionSeed: hex.EncodeToString(seed),
	}
	go func() {
		for {
			time.Sleep(5 * time.Minute)
			e.mu.Lock()
			e.cookieCache = make(map[string]*cookieEntry)
			e.mu.Unlock()
		}
	}()
	return e
}

func (e *bypassEngine) canvasHash() string {
	h := sha256.Sum256([]byte("Canvas_Simulator_" + e.sessionSeed + "_1440x900"))
	return hex.EncodeToString(h[:])[:16]
}

func (e *bypassEngine) flushCookies(host string) {
	e.mu.Lock()
	delete(e.cookieCache, host)
	e.mu.Unlock()
}

// preflightCookies NEVER blocks the caller: it returns whatever cookie
// jar is on hand (fresh or stale, possibly empty) and refreshes in the
// background when the entry is missing or older than cookieTTL. This
// removes a full upstream round-trip from the request hot path.
func (e *bypassEngine) preflightCookies(target *url.URL, transport *http.Transport, cfg Config) string {
	host := target.Hostname()

	e.mu.Lock()
	entry, ok := e.cookieCache[host]
	fresh := ok && time.Since(entry.fetchedAt) < cookieTTL
	if fresh {
		e.mu.Unlock()
		return entry.val
	}
	if _, busy := e.inflight[host]; !busy {
		call := &preflightCall{done: make(chan struct{})}
		e.inflight[host] = call
		go e.doPreflight(target.Hostname(), call, transport, cfg)
	}
	var stale string
	if ok {
		stale = entry.val
	}
	e.mu.Unlock()
	return stale
}

func (e *bypassEngine) doPreflight(host string, call *preflightCall, transport *http.Transport, cfg Config) {
	defer func() {
		close(call.done)
		e.mu.Lock()
		delete(e.inflight, host)
		e.mu.Unlock()
	}()

	target := &url.URL{Scheme: "https", Host: host, Path: "/"}
	client := &http.Client{
		Transport: transport,
		Timeout:   cfg.ReqTimeout,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	req, err := http.NewRequest(http.MethodGet, target.String(), nil)
	if err != nil {
		return
	}
	fp := pickFingerprint()
	req.Header.Set("User-Agent", fp.ua)
	req.Header.Set("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8")
	req.Header.Set("Accept-Language", "en-US,en;q=0.9")
	req.Header.Set("Sec-Fetch-Dest", "document")
	req.Header.Set("Sec-Fetch-Mode", "navigate")
	req.Header.Set("Sec-Fetch-Site", "none")
	req.Header.Set("Sec-Fetch-User", "?1")
	req.Header.Set("Upgrade-Insecure-Requests", "1")

	resp, err := client.Do(req)
	if err != nil {
		return
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))

	var parts []string
	for _, c := range resp.Cookies() {
		parts = append(parts, c.Name+"="+c.Value)
	}
	cookieStr := strings.Join(parts, "; ")
	e.mu.Lock()
	e.cookieCache[host] = &cookieEntry{val: cookieStr, fetchedAt: time.Now()}
	e.mu.Unlock()
}

func pickFingerprint() fingerprint {
	b := make([]byte, 1)
	rand.Read(b)
	return fingerprints[int(b[0])%len(fingerprints)]
}

func (e *bypassEngine) craftBypassHeaders(targetStr string, original http.Header, transport *http.Transport, cfg Config) http.Header {
	if strings.Contains(targetStr, "api.telegram.org") || strings.Contains(targetStr, "t.me") {
		h := http.Header{}
		ua := original.Get("User-Agent")
		if ua == "" {
			ua = "TelegramBot/1.0"
		}
		h.Set("User-Agent", ua)
		h.Set("Connection", "keep-alive")
		return h
	}

	target, err := url.Parse(targetStr)
	if err != nil {
		return http.Header{}
	}
	fp := pickFingerprint()
	cookies := e.preflightCookies(target, transport, cfg)

	h := http.Header{}
	h.Set("User-Agent", fp.ua)
	h.Set("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8,application/signed-exchange;v=b3;q=0.7")
	h.Set("Accept-Language", "en-US,en;q=0.9")
	h.Set("Accept-Encoding", "gzip, deflate")
	h.Set("Connection", "keep-alive")
	h.Set("Sec-Ch-Ua", fp.sec)
	h.Set("Sec-Ch-Ua-Mobile", fp.mobile)
	h.Set("Sec-Ch-Ua-Platform", fp.plat)
	h.Set("Sec-Fetch-Dest", "document")
	h.Set("Sec-Fetch-Mode", "navigate")
	h.Set("Sec-Fetch-Site", "none")
	h.Set("Sec-Fetch-User", "?1")
	h.Set("Upgrade-Insecure-Requests", "1")
	h.Set("Sec-Gpc", "1")
	h.Set("Priority", "u=0, i")
	h.Set("X-Canvas-Hash", e.canvasHash())

	if cookies != "" {
		h.Set("Cookie", cookies)
	}
	if orig := original.Get("Cookie"); orig != "" {
		if existing := h.Get("Cookie"); existing != "" {
			h.Set("Cookie", existing+"; "+orig)
		} else {
			h.Set("Cookie", orig)
		}
	}
	h.Del("Host")
	return h
}

func isChallengeResponse(status int, body []byte) bool {
	if status == http.StatusForbidden || status == http.StatusServiceUnavailable {
		return true
	}
	for _, marker := range []string{"challenge-platform", "cf-turnstile", "Just a moment"} {
		if strings.Contains(string(body), marker) {
			return true
		}
	}
	return false
}

// ============================================================
// HTTP proxy handler
// ============================================================

type httpProxy struct {
	engine    *bypassEngine
	transport *http.Transport
	limiter   *connLimiter
	cfg       Config
	clients   *http.Client // built once, reused for all requests
}

func (p *httpProxy) handle(w http.ResponseWriter, r *http.Request, targetStr string, retry int) {
	if !p.limiter.acquire() {
		http.Error(w, "Proxy Overloaded", http.StatusTooManyRequests)
		return
	}
	defer p.limiter.release()

	headers := p.engine.craftBypassHeaders(targetStr, r.Header, p.transport, p.cfg)

	var body io.Reader
	if r.Method != http.MethodGet && r.Method != http.MethodHead && r.Body != nil {
		body = &countingReader{r: r.Body}
	}
	req, err := http.NewRequestWithContext(r.Context(), r.Method, targetStr, body)
	if err != nil {
		http.Error(w, "Bad Target", http.StatusBadRequest)
		return
	}
	req.Header = headers

	ctx, cancel := context.WithTimeout(r.Context(), p.cfg.ReqTimeout)
	defer cancel()
	req = req.WithContext(ctx)

	resp, err := p.client().Do(req)
	if err != nil {
		http.Error(w, "Proxy Timeout", http.StatusGatewayTimeout)
		return
	}
	defer resp.Body.Close()

	// Challenge detection with retry (up to 2, like the original).
	if resp.StatusCode == http.StatusForbidden && retry < 2 {
		const sniffLimit = 256 * 1024
		if strings.Contains(resp.Header.Get("Content-Type"), "text/html") {
			bodyBytes, _ := io.ReadAll(io.LimitReader(resp.Body, sniffLimit))
			if isChallengeResponse(resp.StatusCode, bodyBytes) {
				log.Printf("[BYPASS] Challenge detected at %s. Flushing cache & retrying...", targetStr)
				if u, perr := url.Parse(targetStr); perr == nil {
					p.engine.flushCookies(u.Hostname())
				}
				p.handle(w, r, targetStr, retry+1)
				return
			}
			w.Header().Set("Content-Type", "text/html")
			w.WriteHeader(http.StatusForbidden)
			w.Write(bodyBytes)
			return
		}
	}

	for k, vals := range resp.Header {
		if strings.EqualFold(k, "Content-Encoding") {
			continue
		}
		for _, v := range vals {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	pooledCopyTo(w, &countingReader{r: resp.Body})
}

// countingReader/Writer feed the /metrics byte totals so the stats
// endpoint reflects actual traffic, not just request counts.
type countingReader struct {
	r io.Reader
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	stats.bytesUp.Add(uint64(n))
	return n, err
}

// pooledCopyTo streams a body with a recycled 32 KiB buffer to avoid a
// per-response allocation (and per-chunk growth) under heavy traffic.
var respBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 32*1024)
		return &b
	},
}

func pooledCopyTo(dst io.Writer, src io.Reader) {
	bufp := respBufPool.Get().(*[]byte)
	defer respBufPool.Put(bufp)
	io.CopyBuffer(dst, src, *bufp)
}

// ============================================================
// Low-level utilities
// ============================================================

func tcpConnect(ctx context.Context, host, port string) (net.Conn, error) {
	d := net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}
	c, err := d.DialContext(ctx, "tcp", net.JoinHostPort(host, port))
	if err != nil {
		return nil, err
	}
	tuneConn(c)
	return c, nil
}

// tuneConn applies low-latency knobs to a raw connection:
// TCP_NODELAY (no Nagle batching delay), keepalive, big socket buffers.
func tuneConn(c net.Conn) {
	if tc, ok := c.(*net.TCPConn); ok {
		tc.SetNoDelay(true) // critical for latency: disable Nagle
		tc.SetKeepAlive(true)
		tc.SetKeepAlivePeriod(30 * time.Second)
		tc.SetReadBuffer(64 * 1024)
		tc.SetWriteBuffer(64 * 1024)
	}
}

// copyBufPool recycles 64 KiB copy buffers so heavy tunnel traffic does
// not allocate a fresh buffer per connection.
var copyBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 64*1024)
		return &b
	},
}

func pooledCopy(dst io.Writer, src io.Reader) {
	bufp := copyBufPool.Get().(*[]byte)
	defer copyBufPool.Put(bufp)
	io.CopyBuffer(dst, src, *bufp)
}

// bridge pipes two raw conns with pooled buffered copies. When either
// side finishes (EOF or error) both are closed so nothing leaks.
func bridge(client, upstream net.Conn) {
	defer client.Close()
	defer upstream.Close()
	done := make(chan struct{}, 2)
	go func() {
		pooledCopy(upstream, client)
		// Half-close: tell upstream the client is done writing.
		if tc, ok := upstream.(*net.TCPConn); ok {
			tc.CloseWrite()
		}
		done <- struct{}{}
	}()
	go func() {
		pooledCopy(client, upstream)
		if tc, ok := client.(*net.TCPConn); ok {
			tc.CloseWrite()
		}
		done <- struct{}{}
	}()
	<-done
}

// ============================================================
// CONNECT tunnel (HTTPS)
// ============================================================

func handleHTTPSTunnel(w http.ResponseWriter, r *http.Request, limiter *connLimiter, cfg Config) {
	if !limiter.acquire() {
		http.Error(w, "Proxy Overloaded", http.StatusTooManyRequests)
		return
	}
	defer limiter.release()

	hijacker, ok := w.(http.Hijacker)
	if !ok {
		http.Error(w, "Hijacking unsupported", http.StatusInternalServerError)
		return
	}
	clientConn, buf, err := hijacker.Hijack()
	if err != nil {
		return
	}
	defer clientConn.Close()
	tuneConn(clientConn)
	stats.tunnels.Add(1)

	host, port, _ := net.SplitHostPort(r.Host)
	if port == "" {
		port = "443"
	}
	ctx, cancel := context.WithTimeout(context.Background(), cfg.DialTimeout)
	upstream, err := tcpConnect(ctx, host, port)
	cancel()
	if err != nil {
		fmt.Fprintf(clientConn, "HTTP/1.1 502 Bad Gateway\r\n\r\n")
		return
	}
	defer upstream.Close()

	fmt.Fprintf(clientConn, "HTTP/1.1 200 Connection Established\r\n\r\n")
	if head := buf.Reader.Buffered(); head > 0 {
		early := make([]byte, head)
		buf.Reader.Read(early)
		upstream.Write(early)
	}
	bridge(clientConn, upstream)
}

// ============================================================
// SOCKS5 state machine
// ============================================================

func handleSocks5Conn(socket net.Conn, cfg Config) {
	defer func() {
		if rec := recover(); rec != nil {
			log.Printf("[SAFE] socks panic survived: %v", rec)
			stats.errors.Add(1)
		}
	}()
	defer socket.Close()
	tuneConn(socket)
	stats.socksReq.Add(1)

	// Handshake deadline: a stalled client must not hold a slot forever.
	_ = socket.SetDeadline(time.Now().Add(cfg.ReqTimeout))

	// --- VERSION handshake: expect 05 xx (methods), reply NO AUTH.
	header := make([]byte, 3)
	if _, err := io.ReadFull(socket, header); err != nil {
		return
	}
	if header[0] != 0x05 {
		return
	}
	// drain any extra advertised methods beyond what we read
	if n := int(header[1]) - 1; n > 0 {
		io.CopyN(io.Discard, socket, int64(n))
	}
	if _, err := socket.Write([]byte{0x05, 0x00}); err != nil {
		return
	}

	// --- REQUEST
	head := make([]byte, 4)
	if _, err := io.ReadFull(socket, head); err != nil {
		return
	}
	if head[0] != 0x05 {
		return
	}
	var host string
	var port int
	parseAddr := func(atyp byte, r io.Reader) (string, int, error) {
		switch atyp {
		case 0x01: // IPv4
			addr := make([]byte, 6)
			if _, err := io.ReadFull(r, addr); err != nil {
				return "", 0, err
			}
			return net.IP(addr[:4]).String(), int(addr[4])<<8 | int(addr[5]), nil
		case 0x03: // domain
			lenBuf := make([]byte, 1)
			if _, err := io.ReadFull(r, lenBuf); err != nil {
				return "", 0, err
			}
			name := make([]byte, lenBuf[0])
			if _, err := io.ReadFull(r, name); err != nil {
				return "", 0, err
			}
			portBuf := make([]byte, 2)
			if _, err := io.ReadFull(r, portBuf); err != nil {
				return "", 0, err
			}
			return string(name), int(portBuf[0])<<8 | int(portBuf[1]), nil
		case 0x04: // IPv6
			addr := make([]byte, 18)
			if _, err := io.ReadFull(r, addr); err != nil {
				return "", 0, err
			}
			ip := net.IP(addr[:16])
			return ip.String(), int(addr[16])<<8 | int(addr[17]), nil
		}
		return "", 0, fmt.Errorf("unsupported atyp %d", atyp)
	}

	if head[1] != 0x01 && head[1] != 0x03 { // CONNECT or UDP ASSOCIATE only
		replySocks(socket, 0x07) // command not supported
		return
	}
	h, p, err := parseAddr(head[3], socket)
	if err != nil {
		replySocks(socket, 0x01)
		return
	}
	host, port = h, p

	switch head[1] {
	case 0x01: // CONNECT
		ctx, cancel := context.WithTimeout(context.Background(), cfg.DialTimeout)
		upstream, err := tcpConnect(ctx, host, fmt.Sprintf("%d", port))
		cancel()
		if err != nil {
			replySocks(socket, 0x05)
			return
		}
		defer upstream.Close()

		socket.Write([]byte{0x05, 0x00, 0x00, 0x01, 0, 0, 0, 0, 0, 0})
		// Clear the handshake deadline: the tunnel itself is long-lived.
		_ = socket.SetDeadline(time.Time{})
		bridge(socket, upstream)

	case 0x03: // UDP ASSOCIATE
		_ = socket.SetDeadline(time.Time{})
		relay, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4zero, Port: 0})
		if err != nil {
			replySocks(socket, 0x01)
			return
		}
		bound := relay.LocalAddr().(*net.UDPAddr)
		// BND.ADDR: primary interface IP so clients can actually send
		// datagrams to the relay (0.0.0.0 is not sendable).
		bindIP := primaryIPv4()
		reply := []byte{0x05, 0x00, 0x00, 0x01}
		reply = append(reply, net.ParseIP(bindIP).To4()...)
		reply = append(reply, byte(bound.Port>>8), byte(bound.Port))
		if _, err := socket.Write(reply); err != nil {
			relay.Close()
			return
		}
		socks5UDPRelay(socket, relay, cfg)
	}
}

// ============================================================
// WebSocket tunneling
// ============================================================

// handleWebSocketTunnel implements the original's /ws://host/path feature
// (open an upstream WebSocket and pipe frames), using a minimal RFC 6455
// client + server handshake with raw frame piping — stdlib only.
func handleWebSocketTunnel(w http.ResponseWriter, r *http.Request, targetStr string, limiter *connLimiter, cfg Config) {
	if !limiter.acquire() {
		http.Error(w, "Proxy Overloaded", http.StatusTooManyRequests)
		return
	}
	defer limiter.release()

	if !strings.Contains(targetStr, "://") {
		http.Error(w, "Invalid Target", http.StatusBadGateway)
		return
	}
	// ws:// -> http://, wss:// -> https://
	httpURL := strings.Replace(targetStr, "ws://", "http://", 1)
	httpURL = strings.Replace(httpURL, "wss://", "https://", 1)
	target, err := url.Parse(httpURL)
	if err != nil {
		http.Error(w, "Invalid Target", http.StatusBadGateway)
		return
	}
	port := target.Port()
	if port == "" {
		if target.Scheme == "https" {
			port = "443"
		} else {
			port = "80"
		}
	}

	keyBytes := make([]byte, 16)
	rand.Read(keyBytes)
	key := base64.StdEncoding.EncodeToString(keyBytes)

	dialAddr := net.JoinHostPort(target.Hostname(), port)
	upstream, err := net.DialTimeout("tcp", dialAddr, cfg.DialTimeout)
	if err != nil {
		http.Error(w, "Upstream WS Error", http.StatusBadGateway)
		return
	}
	tuneConn(upstream)

	path := target.RequestURI()
	reqStr := fmt.Sprintf("GET %s HTTP/1.1\r\nHost: %s\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: %s\r\nSec-WebSocket-Version: 13\r\n\r\n",
		path, target.Host, key)
	if _, err := upstream.Write([]byte(reqStr)); err != nil {
		upstream.Close()
		http.Error(w, "Upstream WS Error", http.StatusBadGateway)
		return
	}

	// Read upstream 101 response headers (buffered, with deadline).
	_ = upstream.SetDeadline(time.Now().Add(cfg.ReqTimeout))
	var hdr []byte
	chunk := make([]byte, 512)
	for len(hdr) < 8192 {
		n, rerr := upstream.Read(chunk)
		if rerr != nil || n == 0 {
			upstream.Close()
			http.Error(w, "Upstream WS Error", http.StatusBadGateway)
			return
		}
		hdr = append(hdr, chunk[:n]...)
		if len(hdr) >= 4 && strings.HasSuffix(string(hdr), "\r\n\r\n") {
			break
		}
	}
	if !strings.Contains(string(hdr), " 101 ") {
		upstream.Close()
		http.Error(w, "Upstream WS Error", http.StatusBadGateway)
		return
	}

	// Server-side handshake with the browser client.
	hj, ok := w.(http.Hijacker)
	if !ok {
		upstream.Close()
		http.Error(w, "Hijacking unsupported", http.StatusInternalServerError)
		return
	}
	clientConn, _, err := hj.Hijack()
	if err != nil {
		upstream.Close()
		return
	}
	defer clientConn.Close()
	defer upstream.Close()

	fmt.Fprintf(clientConn, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: %s\r\n\r\n", wsAccept(key))

	// Clear deadlines: the tunnel is long-lived.
	_ = upstream.SetDeadline(time.Time{})
	if tc, ok := clientConn.(*net.TCPConn); ok {
		tc.SetDeadline(time.Time{})
	}

	// Pipe raw frames both ways.
	bridge(clientConn, upstream)
}

// replySocks sends a reply code with null bound address.
func replySocks(socket net.Conn, code byte) {
	socket.Write([]byte{0x05, code, 0x00, 0x01, 0, 0, 0, 0, 0, 0})
}

// primaryIPv4 returns the first non-loopback IPv4 on the host, used as
// the UDP relay BND.ADDR so clients can actually send to it.
func primaryIPv4() string {
	ifaces, _ := net.Interfaces()
	for _, iface := range ifaces {
		if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagLoopback != 0 {
			continue
		}
		addrs, err := iface.Addrs()
		if err != nil {
			continue
		}
		for _, a := range addrs {
			if ipnet, ok := a.(*net.IPNet); ok && ipnet.IP.To4() != nil {
				return ipnet.IP.String()
			}
		}
	}
	return "0.0.0.0"
}

// socks5UDPRelay implements UDP ASSOCIATE: the client sends datagrams to
// the relay address with a 10-byte SOCKS5 UDP header (RSV, FRAG, ATYP,
// DST.ADDR, DST.PORT); the relay forwards them to the target and sends
// replies back with the same header. Per-target UDP sockets, idle sweep.
func socks5UDPRelay(client net.Conn, relay *net.UDPConn, cfg Config) {
	type entry struct {
		dst        *net.UDPAddr
		conn       *net.UDPConn
		clientAddr *net.UDPAddr // where replies go
		last       time.Time
	}
	entries := make(map[string]*entry)
	var mu sync.Mutex
	done := make(chan struct{})
	defer close(done)

	// Lifecycle: the relay lives as long as the client uses it. Closing the
	// TCP control conn does NOT kill it immediately (clients may close the
	// control conn but keep sending UDP), so we tear down only when: the
	// TCP conn is closed and no UDP traffic for 5s, no UDP traffic for
	// 5 minutes, or the session exceeds 30 minutes. This bounds leaks
	// without breaking the "close control, keep using UDP" pattern.
	var tcpClosed atomic.Bool
	var lastActivity atomic.Int64
	lastActivity.Store(time.Now().UnixNano())
	sessionStart := time.Now()
	go func() {
		buf := make([]byte, 1)
		for {
			if _, err := client.Read(buf); err != nil {
				tcpClosed.Store(true)
				return
			}
		}
	}()

	stop := make(chan struct{})
	defer func() {
		mu.Lock()
		for _, e := range entries {
			e.conn.Close()
		}
		mu.Unlock()
		relay.Close()
	}()

	cleanup := time.NewTicker(1 * time.Second)
	defer cleanup.Stop()
	go func() {
		for {
			select {
			case <-cleanup.C:
				now := time.Now()
				lastA := time.Unix(0, lastActivity.Load())
				if now.Sub(sessionStart) > 30*time.Minute ||
					(tcpClosed.Load() && now.Sub(lastA) > 5*time.Second) ||
					now.Sub(lastA) > 5*time.Minute {
					close(stop)
					return
				}
				mu.Lock()
				for k, e := range entries {
					if now.Sub(e.last) > 120*time.Second {
						e.conn.Close()
						delete(entries, k)
					}
				}
				mu.Unlock()
			case <-done:
				return
			}
		}
	}()

	buf := make([]byte, 65535+64)
	debugUDP := os.Getenv("PROXY_DEBUG_UDP") != ""
	for {
		select {
		case <-done:
			return
		case <-stop:
			return
		default:
		}
		// Bounded read so the stop/lifecycle checks run periodically.
		_ = relay.SetReadDeadline(time.Now().Add(2 * time.Second))
		n, src, err := relay.ReadFromUDP(buf)
		if err != nil {
			if ne, ok := err.(net.Error); ok && ne.Timeout() {
				select {
				case <-done:
					return
				case <-stop:
					return
				default:
					continue
				}
			}
			select {
			case <-done:
				return
			case <-stop:
				return
			default:
				return
			}
		}
		lastActivity.Store(time.Now().UnixNano())
		if debugUDP {
			log.Printf("[UDP] relay got %d bytes from %v", n, src)
		}
		// Parse SOCKS5 UDP header: RSV(2) FRAG(1) ATYP(1) DST.ADDR DST.PORT
		if n < 10 {
			continue
		}
		atyp := buf[3]
		var dst *net.UDPAddr
		var headerLen int
		switch atyp {
		case 0x01:
			if n < 10 {
				continue
			}
			dst = &net.UDPAddr{IP: net.IP(buf[4:8]), Port: int(buf[8])<<8 | int(buf[9])}
			headerLen = 10
		case 0x03:
			l := int(buf[4])
			if n < 5+l+2 {
				continue
			}
			dst = &net.UDPAddr{IP: net.ParseIP(string(buf[5 : 5+l])), Port: int(buf[5+l])<<8 | int(buf[6+l])}
			headerLen = 5 + l + 2
		case 0x04:
			if n < 22 {
				continue
			}
			dst = &net.UDPAddr{IP: net.IP(buf[4:20]), Port: int(buf[20])<<8 | int(buf[21])}
			headerLen = 22
		default:
			continue
		}
		if buf[2] != 0 { // FRAG != 0: fragmented, unsupported
			continue
		}
		payload := buf[headerLen:n]

		key := dst.String()
		mu.Lock()
		e := entries[key]
		if e == nil {
			c, err := net.DialUDP("udp", nil, dst)
			if err != nil {
				mu.Unlock()
				continue
			}
			e = &entry{dst: dst, conn: c, clientAddr: src, last: time.Now()}
			entries[key] = e
			go func(e *entry) {
				ebuf := make([]byte, 65535)
				for {
					m, _, err := e.conn.ReadFromUDP(ebuf)
					if err != nil {
						return
					}
					// Build reply header for e.dst (IPv4 or IPv6), then
					// payload, and send it back over the UDP relay socket
					// to the client's address (TCP cannot carry UDP replies).
					reply := make([]byte, 0, 22+len(ebuf))
					reply = append(reply, buildUDPHeader(e.dst, nil)...)
					reply = append(reply, ebuf[:m]...)
					select {
					case <-done:
						return
					case <-stop:
						return
					default:
					}
					if _, err := relay.WriteToUDP(reply, e.clientAddr); err != nil {
						return
					}
				}
			}(e)
		}
		e.last = time.Now()
		mu.Unlock()

		if _, err := e.conn.Write(payload); err != nil {
			if debugUDP {
				log.Printf("[UDP] forward to %v failed: %v", dst, err)
			}
			// drop the entry so it is recreated next time
			mu.Lock()
			if cur, ok := entries[key]; ok && cur == e {
				e.conn.Close()
				delete(entries, key)
			}
			mu.Unlock()
		}
	}
}

// buildUDPHeader builds the SOCKS5 UDP header for dst (IPv4/IPv6),
// or just the address portion when payload is nil.
func buildUDPHeader(dst *net.UDPAddr, payload []byte) []byte {
	var hdr []byte
	if dst.IP.To4() != nil {
		hdr = append(hdr, 0, 0, 0, 0x01)
		hdr = append(hdr, dst.IP.To4()...)
		hdr = append(hdr, byte(dst.Port>>8), byte(dst.Port))
	} else {
		hdr = append(hdr, 0, 0, 0, 0x04)
		hdr = append(hdr, dst.IP.To16()...)
		hdr = append(hdr, byte(dst.Port>>8), byte(dst.Port))
	}
	return append(hdr, payload...)
}

func wsAccept(key string) string {
	h := sha1.New()
	// RFC 6455: SHA-1 + base64 of key + magic GUID.
	h.Write([]byte(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
	return base64.StdEncoding.EncodeToString(h.Sum(nil))
}

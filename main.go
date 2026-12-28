// ULTIMATE UNIVERSAL HYBRID PROXY — native Go port (stdlib only).
// HTTP(S) forward proxy with bypass engine, CONNECT tunneling, SOCKS5
// server, and WebSocket tunneling. Tuned for high concurrency:
// shared connection pooling, global concurrency limit, TCP keepalive,
// panic guards, and graceful shutdown.
package main

import (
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
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// cookieTTL: how long a cached cookie jar is considered fresh. Preflight
// refresh happens in the background so requests are never blocked by it.
const cookieTTL = 60 * time.Second

type Config struct {
	HTTPPort    int
	SocksPort   int
	Host        string
	MaxConns    int           // max concurrent tunneled/proxied connections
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
	return Config{
		HTTPPort:    envInt("PROXY_HTTP_PORT", 11560),
		SocksPort:   envInt("PROXY_SOCKS_PORT", 1080),
		Host:        host,
		MaxConns:    envInt("PROXY_MAX_CONNS", 8192),
		DialTimeout: envDur("PROXY_DIAL_TIMEOUT", 10*time.Second),
		ReqTimeout:  envDur("PROXY_REQ_TIMEOUT", 15*time.Second),
		IdleTimeout: envDur("PROXY_IDLE_TIMEOUT", 90*time.Second),
	}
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
			}
		}()
		switch {
		case r.Method == http.MethodConnect:
			handleHTTPSTunnel(w, r, limiter, cfg)
		case strings.HasPrefix(r.URL.Path, "/ws://") || strings.HasPrefix(r.URL.Path, "/wss://"):
			tURL := strings.TrimPrefix(r.URL.Path, "/") + r.URL.RawQuery
			handleWebSocketTunnel(w, r, tURL, limiter, cfg)
		case r.URL.IsAbs():
			proxy.handle(w, r, r.URL.String(), 0)
		default:
			fmt.Fprintf(w, "🛡️ ULTIMATE PROXY (GO)\nHTTP/S: %d\nSOCKS5: %d\nBypass: Active\nConns: up to %d\n", cfg.HTTPPort, cfg.SocksPort, cfg.MaxConns)
		}
	})

	httpServer := &http.Server{
		Addr:              fmt.Sprintf("%s:%d", cfg.Host, cfg.HTTPPort),
		Handler:           handler,
		ReadHeaderTimeout: 30 * time.Second,
		IdleTimeout:        cfg.IdleTimeout,
		MaxHeaderBytes:    1 << 16,
		ErrorLog:          log.New(os.Stderr, "[HTTP] ", log.LstdFlags),
	}

	ln, err := net.Listen("tcp", httpServer.Addr)
	if err != nil {
		log.Fatalf("[SAFE] http listen: %v", err)
	}
	go func() {
		if err := httpServer.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("[SAFE] http server: %v", err)
		}
	}()
	log.Printf("[GO] HTTP Proxy on %d", cfg.HTTPPort)

	socksAddr := fmt.Sprintf("%s:%d", cfg.Host, cfg.SocksPort)
	socksListener, err := net.Listen("tcp", socksAddr)
	if err != nil {
		log.Fatalf("[SAFE] socks listen: %v", err)
	}
	socksDone := make(chan struct{})
	go func() {
		defer close(socksDone)
		log.Printf("[GO] SOCKS5 on %d", cfg.SocksPort)
		for {
			conn, err := socksListener.Accept()
			if err != nil {
				// Accept failing usually means we're shutting down.
				log.Printf("[SAFE] socks accept: %v", err)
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
	socksListener.Close()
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

// ============================================================
// Shared transport: one pooled client for all upstream requests,
// so keep-alive connections are reused across proxied requests
// instead of dialing fresh per request (huge win under load).
// ============================================================

func newSharedTransport(cfg Config) *http.Transport {
	t := &http.Transport{
		Proxy: nil, // direct egress
		DialContext: (&net.Dialer{
			Timeout:         cfg.DialTimeout,
			KeepAlive:       30 * time.Second,
			FallbackDelay:   200 * time.Millisecond, // happy eyeballs: v4/v6 race
			DualStack:       true,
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
	val        string
	fetchedAt  time.Time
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
	engine   *bypassEngine
	transport *http.Transport
	limiter  *connLimiter
	cfg      Config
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
		body = r.Body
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

	client := &http.Client{
		Transport: p.transport,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 10 {
				return http.ErrUseLastResponse
			}
			return nil
		},
	}
	resp, err := client.Do(req)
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
	io.Copy(w, resp.Body)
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
		}
	}()
	defer socket.Close()
	tuneConn(socket)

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
	if head[0] != 0x05 || head[1] != 0x01 { // only CONNECT
		return
	}
	var host string
	var port int
	switch head[3] {
	case 0x01: // IPv4
		addr := make([]byte, 6)
		if _, err := io.ReadFull(socket, addr); err != nil {
			return
		}
		host = net.IP(addr[:4]).String()
		port = int(addr[4])<<8 | int(addr[5])
	case 0x03: // domain
		lenBuf := make([]byte, 1)
		if _, err := io.ReadFull(socket, lenBuf); err != nil {
			return
		}
		name := make([]byte, lenBuf[0])
		if _, err := io.ReadFull(socket, name); err != nil {
			return
		}
		portBuf := make([]byte, 2)
		if _, err := io.ReadFull(socket, portBuf); err != nil {
			return
		}
		host = string(name)
		port = int(portBuf[0])<<8 | int(portBuf[1])
	default:
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), cfg.DialTimeout)
	upstream, err := tcpConnect(ctx, host, fmt.Sprintf("%d", port))
	cancel()
	if err != nil {
		socket.Write([]byte{0x05, 0x05, 0x00, 0x01, 0, 0, 0, 0, 0, 0})
		return
	}
	defer upstream.Close()

	socket.Write([]byte{0x05, 0x00, 0x00, 0x01, 0, 0, 0, 0, 0, 0})
	// Clear the handshake deadline: the tunnel itself is long-lived.
	_ = socket.SetDeadline(time.Time{})
	bridge(socket, upstream)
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

func wsAccept(key string) string {
	h := sha1.New()
	// RFC 6455: SHA-1 + base64 of key + magic GUID.
	h.Write([]byte(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
	return base64.StdEncoding.EncodeToString(h.Sum(nil))
}

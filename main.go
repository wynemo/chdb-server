package main

import (
	"bytes"
	"embed"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/pierrec/lz4/v4"
	"gopkg.in/natefinch/lumberjack.v2"
)

// Embedding the HTML file
//
//go:embed play.html
var content embed.FS

var (
	path string
)

// defaultListen is the ClickHouse-compatible HTTP port, kept as the default so
// existing clients that omit a port keep working.
const defaultListen = ":8123"

// Log rotation settings. Files are named chdb-server-YYYY-MM-DD.log, so a new
// file starts every day; within a day lumberjack splits them by size.
const (
	logPrefix     = "chdb-server"
	logMaxSize    = 32 // megabytes per file
	logMaxBackups = 5  // files kept per day
	logMaxAge     = 7  // days to keep
)

// dateWriter writes to a log file whose name carries the current date. When
// the date changes it switches to a fresh file, giving daily rotation on top
// of lumberjack's size-based split.
//
// Several goroutines log concurrently (one per in-flight request), so the
// date check and the swap are guarded by a mutex.
type dateWriter struct {
	mu   sync.Mutex
	day  string
	dir  string
	path string
	cur  *lumberjack.Logger
}

func newDateWriter(dir string) *dateWriter {
	return &dateWriter{dir: dir}
}

// writerLocked returns the current day's file, opening a new one if the date
// has rolled over. Callers hold w.mu.
func (w *dateWriter) writerLocked() *lumberjack.Logger {
	day := time.Now().Format("2006-01-02")
	if w.cur != nil && day == w.day {
		return w.cur
	}
	if w.cur != nil {
		w.cur.Close()
	}
	w.day = day
	w.path = filepath.Join(w.dir, fmt.Sprintf("%s-%s.log", logPrefix, day))
	w.cur = &lumberjack.Logger{
		Filename:   w.path,
		MaxSize:    logMaxSize,
		MaxBackups: logMaxBackups,
		MaxAge:     logMaxAge,
		Compress:   true,
	}
	w.pruneOldLocked()
	return w.cur
}

// pruneOldLocked deletes date-named logs older than logMaxAge. lumberjack only
// ages out the backups it rotates itself, so whole days of logs would otherwise
// accumulate forever. Callers hold w.mu.
func (w *dateWriter) pruneOldLocked() {
	entries, err := os.ReadDir(w.dir)
	if err != nil {
		return
	}
	cutoff := time.Now().AddDate(0, 0, -logMaxAge)
	for _, e := range entries {
		name := e.Name()
		if !strings.HasPrefix(name, logPrefix+"-") || !strings.HasSuffix(name, ".log") {
			continue
		}
		day, err := time.Parse("2006-01-02", strings.TrimSuffix(strings.TrimPrefix(name, logPrefix+"-"), ".log"))
		if err != nil {
			continue
		}
		if day.Before(cutoff) {
			path := filepath.Join(w.dir, name)
			if path != w.path {
				os.Remove(path)
			}
		}
	}
}

func (w *dateWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.writerLocked().Write(p)
}

func (w *dateWriter) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.cur == nil {
		return nil
	}
	err := w.cur.Close()
	w.cur = nil
	return err
}

// setupLogging points the standard logger at the daily, size-capped log files
// in the current directory.
func setupLogging() (io.Closer, error) {
	dir, err := os.Getwd()
	if err != nil {
		return nil, fmt.Errorf("resolve log directory: %w", err)
	}
	w := newDateWriter(dir)
	// Create the first file now so startup fails loudly on an unwritable
	// directory instead of at the first log line.
	if err := w.writerLocked().Rotate(); err != nil {
		return nil, fmt.Errorf("open log file in %q: %w", dir, err)
	}
	log.SetOutput(w)
	return w, nil
}

func init() {
	path = os.Getenv("DATA_PATH")
	if path == "" {
		path = ".chdb_data"
	}
}

// resolveListenAddr turns a user supplied port/address into a listen address
// for net.Listen. Accepted forms are a bare port ("9000"), an address with a
// port ("127.0.0.1:9000"), a host with a service name (":http"), or an empty
// value meaning defaultListen. IPv6 addresses must use the bracketed form
// ("[::1]:9000").
func resolveListenAddr(s string) (string, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return defaultListen, nil
	}
	// A bare port: digits only, no host part.
	if _, err := strconv.Atoi(s); err == nil {
		if _, err := net.LookupPort("tcp", s); err != nil {
			return "", fmt.Errorf("invalid port %q: %w", s, err)
		}
		return ":" + s, nil
	}
	// Anything else must already carry a host:port (or :service) part.
	if _, _, err := net.SplitHostPort(s); err != nil {
		return "", fmt.Errorf("invalid listen address %q (want PORT, HOST:PORT or :PORT): %w", s, err)
	}
	return s, nil
}

// formatClauseRe matches a "FORMAT <name>" clause (case-insensitive).
var formatClauseRe = regexp.MustCompile(`(?is)\s+FORMAT\s+([A-Za-z][A-Za-z0-9_]*)`)

// extractFormat splits a "FORMAT xxx" clause off the query.
//
// Everything after the format name is returned as data: clients such as
// clickhouse_connect send an INSERT as
//
//	INSERT INTO t (...) FORMAT Native\n<raw bytes>
//
// so that tail is row data and must be preserved byte for byte. data is empty
// when the clause merely ends the query ("SELECT 1 FORMAT Native").
func extractFormat(query string) (sql, format, data string) {
	loc := formatClauseRe.FindStringSubmatchIndex(query)
	if loc == nil {
		return query, "", ""
	}
	format = query[loc[2]:loc[3]]
	sql = strings.TrimSpace(query[:loc[0]])
	// A single trailing newline is just separator noise, not row data.
	data = strings.TrimLeft(query[loc[1]:], "\r\n")
	return sql, format, data
}

// queryWithParams runs query, binding "param_<name>" HTTP parameters as chDB
// {name:Type} placeholders via --param_<name> arguments.
func (s *server) queryWithParams(query, format string, params map[string]string) ([]byte, error) {
	var b strings.Builder
	for k, v := range params {
		fmt.Fprintf(&b, "SET param_%s = '%s';\n", strings.TrimPrefix(k, "param_"), strings.ReplaceAll(v, "'", "\\'"))
	}
	b.WriteString(query)
	return s.db.Query(b.String(), format)
}

// insertWithFormatRe reports whether a query is an INSERT that already carries
// its own FORMAT clause, meaning the request body is row data, not more SQL.
var insertWithFormatRe = regexp.MustCompile(`(?is)^\s*(USE\s+\S+\s*;\s*)?INSERT\b[\s\S]*\bFORMAT\s+[A-Za-z]`)

func isInsertWithFormat(query string) bool {
	return insertWithFormatRe.MatchString(query)
}

// insertDataPrefix matches the SQL head of a request body that carries inline
// row data: the statement up to and including its FORMAT clause, followed by a
// newline separator that ends the SQL text. Insert drivers send exactly this
// shape, e.g. "INSERT INTO t (a, b)\n FORMAT Native\n<binary>".
var insertDataPrefix = regexp.MustCompile(`(?is)^([\s\S]*?\bFORMAT\s+[A-Za-z][A-Za-z0-9_]*)\s*\r?\n`)

// splitInsertData reports whether the body is an INSERT statement followed by
// raw row data, returning the SQL head and the data bytes untouched.
func splitInsertData(body []byte) (head string, data []byte, ok bool) {
	if !isInsertWithFormat(string(body)) {
		return "", nil, false
	}
	loc := insertDataPrefix.FindSubmatchIndex(body)
	if loc == nil {
		return "", nil, false
	}
	// The trailing newline is part of the separator, not the data.
	return string(body[loc[2]:loc[3]]), body[loc[1]:], true
}

// insertRows writes raw format-encoded row data through chDB's streaming insert
// API, which is binary safe. The command-line path cannot be used here: argv is
// NUL-terminated, so Native blocks would be truncated at the first 0x00 byte,
// silently inserting nothing while still reporting success.
func (s *server) insertRows(database, query, format string, data []byte) error {
	return s.db.Insert(database, query, format, data)
}

type server struct {
	db *client
}

func newServer(path string) *server {
	db, err := newClient(path)
	if err != nil {
		log.Fatalf("Error creating session: %v", err)
	}
	return &server{db: db}
}

func (s *server) handleRootPost(w http.ResponseWriter, r *http.Request) {
	// Phase timing: the request body can be many MB, and the existing "Insert
	// done" log only covers the chDB write. Everything before it (socket read,
	// decompress, string copy, regex) was invisible, so record each phase to
	// show where a slow request actually spends its time.
	tReq := time.Now()
	query := r.URL.Query().Get("query")
	format := r.URL.Query().Get("default_format")
	if format == "" {
		format = "TSV"
	}
	database := r.URL.Query().Get("database")
	// Server-side query parameters, sent by clickhouse_connect for {name:Type} placeholders.
	params := make(map[string]string)
	for k, vs := range r.URL.Query() {
		if strings.HasPrefix(k, "param_") && len(vs) > 0 {
			params[k] = vs[0]
		}
	}
	var body string
	var bodyBytes []byte
	var tRead, tDecompress time.Duration
	var rawLen int
	if r.Body != nil {
		b, err := readBodyWithProgress(r, tReq)
		if err != nil {
			http.Error(w, "Error reading request body", http.StatusBadRequest)
			return
		}
		rawLen = len(b)
		tRead = time.Since(tReq)
		tDec := time.Now()
		bodyBytes = decompressBody(r.Header.Get("Content-Encoding"), b)
		tDecompress = time.Since(tDec)
		body = string(bodyBytes)
	}
	tParse := time.Now()
	// The body either carries SQL or, for inserts, the raw row data. Row bytes
	// must never be whitespace-collapsed, so detect that shape first and only
	// fold the body when it is plain SQL.
	var rowData []byte
	if len(bodyBytes) > 0 {
		if head, data, ok := splitInsertData(bodyBytes); ok {
			// Body starts with its own "INSERT ... FORMAT X" statement.
			if query != "" {
				query += " "
			}
			query += head
			rowData = data
		} else if isInsertWithFormat(query) {
			// Statement came from the URL; the whole body is row data.
			rowData = bodyBytes
		} else {
			body = strings.Join(strings.Fields(body), " ")
			if query != "" {
				query += " "
			}
			query += body
		}
	}
	// Honor a "FORMAT xxx" clause, as sent by clients like clickhouse_connect.
	if q, f, d := extractFormat(query); f != "" {
		query, format = q, f
		if d != "" && len(rowData) == 0 {
			rowData = []byte(d)
		}
	}
	// connQuery carries the statement for the connection-based paths: they take
	// a single statement, so the database is selected separately.
	connQuery := query
	if database != "" {
		query = "USE " + database + "; " + query
	}
	parseDur := time.Since(tParse)
	log.Printf("Query: %s [format=%s] [data=%d bytes]\n", query, format, len(rowData))

	if len(rowData) > 0 {
		start := time.Now()
		if err := s.insertRows(database, connQuery, format, rowData); err != nil {
			log.Printf("Insert failed after %v: %v", time.Since(start), err)
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		el := time.Since(start)
		log.Printf("Insert done in %v: %d bytes, %.2f MB/s", el, len(rowData),
			float64(len(rowData))/1e6/el.Seconds())
		log.Printf("Insert phases: read=%.1fms decompress=%.1fms parse=%.1fms insert=%.1fms total=%.1fms raw=%d decoded=%d",
			float64(tRead)/1e6, float64(tDecompress)/1e6, float64(parseDur)/1e6,
			float64(el)/1e6, float64(time.Since(tReq))/1e6, rawLen, len(rowData))
		return
	}

	start := time.Now()
	output, err := s.queryWithParams(query, format, params)
	if err != nil {
		log.Printf("Query failed after %v: %v", time.Since(start), err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	log.Printf("Query done in %v: %d bytes out", time.Since(start), len(output))
	// Native (binary) formats must be written verbatim.
	if _, err := w.Write(output); err != nil {
		log.Printf("Error writing response: %v", err)
	}
}

func (s *server) handlePing(w http.ResponseWriter, r *http.Request) {
	fmt.Fprintln(w, "Ok")
}

func (s *server) handlePlay(w http.ResponseWriter, r *http.Request) {
	data, err := content.ReadFile("play.html")
	if err != nil {
		http.Error(w, "Unable to open play.html", http.StatusInternalServerError)
		return
	}
	http.ServeContent(w, r, "play.html", time.Now(), bytes.NewReader(data))
}

func (s *server) handleNotFound(w http.ResponseWriter, r *http.Request) {
	data, err := content.ReadFile("play.html")
	if err != nil {
		http.Error(w, "Unable to open play.html", http.StatusInternalServerError)
		return
	}
	http.ServeContent(w, r, "play.html", time.Now(), bytes.NewReader(data))
}

func main() {
	s := newServer(path)
	mux := http.NewServeMux()

	// Register specific handlers
	mux.HandleFunc("/play", s.handlePlay)
	mux.HandleFunc("/ping", s.handlePing)

	// Catch-all handler: place this last
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/":
			if r.Method == http.MethodPost {
				s.handleRootPost(w, r)
				return
			}
			http.Redirect(w, r, "/play", http.StatusFound)
		default:
			s.handleNotFound(w, r) // Use this for 404 responses
		}
	})

	// Flags override the environment, which overrides the default, so the
	// binary can be pointed at another port without environment plumbing.
	listen := os.Getenv("LISTEN_ADDR")
	flag.StringVar(&listen, "listen", listen, "listen address, e.g. 9000, 127.0.0.1:9000 or :9000 (env LISTEN_ADDR)")
	port := flag.Int("port", 0, "listen port shortcut, overrides -listen when set")
	dataPath := flag.String("data-path", path, "chDB session data directory (env DATA_PATH)")
	flag.Parse()

	logOut, err := setupLogging()
	if err != nil {
		log.Fatalf("%v", err)
	}
	defer logOut.Close()

	if *dataPath != "" {
		path = *dataPath
	}
	if *port != 0 {
		if *port < 1 || *port > 65535 {
			log.Fatalf("invalid -port %d: must be between 1 and 65535", *port)
		}
		listen = strconv.Itoa(*port)
	}
	addr, err := resolveListenAddr(listen)
	if err != nil {
		log.Fatal(err)
	}

	log.Printf("Listening on %s (data path %s)", addr, path)
	log.Fatal(http.ListenAndServe(addr, mux))
}

// readBodyWithProgress reads the whole request body while sampling how the
// bytes arrive. A slow request is often slow before any query runs: the client
// uploads tens of MB over a real network, and io.ReadAll only reports the total
// wait. Sampling every 500ms tells whether the transfer is a steady bandwidth
// ceiling or stalls, which points at the network vs. the client's send pacing.
func readBodyWithProgress(r *http.Request, start time.Time) ([]byte, error) {
	var mu sync.Mutex
	var received int64
	done := make(chan struct{})
	go func() {
		t := time.NewTicker(500 * time.Millisecond)
		defer t.Stop()
		lastN := int64(0)
		lastT := start
		for {
			select {
			case now := <-t.C:
				mu.Lock()
				n := received
				mu.Unlock()
				dt := now.Sub(lastT).Seconds()
				rate := 0.0
				if dt > 0 {
					rate = float64(n-lastN) / dt / 1e6
				}
				log.Printf("Read progress: %d bytes total, %.2f MB/s (last 500ms)", n, rate)
				lastN, lastT = n, now
			case <-done:
				return
			}
		}
	}()
	rc := &countingReader{r: r.Body, n: &received, mu: &mu}
	b, err := io.ReadAll(rc)
	close(done)
	return b, err
}

type countingReader struct {
	r  io.Reader
	n  *int64
	mu *sync.Mutex
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	if n > 0 {
		c.mu.Lock()
		*c.n += int64(n)
		c.mu.Unlock()
	}
	return n, err
}

// lz4FrameMagic is the LZ4 frame header (0x184D2204 little endian), which
// clickhouse_connect prepends to compressed HTTP bodies.
var lz4FrameMagic = []byte{0x04, 0x22, 0x4d, 0x18}

// decompressBody undoes an HTTP content encoding, or an LZ4 frame that a driver
// applied to the body without declaring it in Content-Encoding.
func decompressBody(encoding string, body []byte) []byte {
	if len(body) == 0 {
		return body
	}
	enc := strings.ToLower(strings.TrimSpace(encoding))
	switch enc {
	case "lz4":
	case "":
		if !bytes.HasPrefix(body, lz4FrameMagic) {
			return body
		}
	default:
		// gzip/zstd/brotli are not expected from the drivers we serve; leave as is.
		return body
	}
	r := lz4.NewReader(bytes.NewReader(body))
	out, err := io.ReadAll(r)
	if err != nil {
		log.Printf("Failed to decompress request body: %v", err)
		return body
	}
	return out
}

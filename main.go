package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
)

func main() {
	port := env("PORT", "8080")
	redisURL := os.Getenv("REDIS_URL")
	if redisURL == "" {
		log.Fatal("REDIS_URL is required")
	}
	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		log.Fatal("DATABASE_URL is required")
	}
	prefix := os.Getenv("REDIS_PREFIX")
	if prefix == "" {
		prefix = "demo:"
	}
	if !strings.HasSuffix(prefix, ":") {
		prefix += ":"
	}

	db, err := sql.Open("pgx", databaseURL)
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(4)
	db.SetConnMaxLifetime(time.Minute)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		log.Fatal(err)
	}
	if err := ensureTable(ctx, db); err != nil {
		log.Fatal(err)
	}

	var mu sync.Mutex
	seen := []string{}

	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		keys, err := writeRandomKeys(redisURL, prefix, 5)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		if err := saveKeys(r.Context(), db, keys); err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		mu.Lock()
		for _, item := range keys {
			seen = append(seen, item["key"])
		}
		if len(seen) > 100 {
			seen = seen[len(seen)-100:]
		}
		mu.Unlock()
		writeJSON(w, map[string]any{
			"ok":     true,
			"prefix": prefix,
			"wrote":  keys,
			"stored": "redis+postgres",
		})
	})
	http.HandleFunc("/keys", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		names := append([]string{}, seen...)
		mu.Unlock()
		redisKeys, err := getKeys(redisURL, names)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		dbKeys, err := listDBKeys(r.Context(), db, 50)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		writeJSON(w, map[string]any{
			"ok":     true,
			"prefix": prefix,
			"redis":  redisKeys,
			"db":     dbKeys,
		})
	})
	http.HandleFunc("/db", func(w http.ResponseWriter, r *http.Request) {
		dbKeys, err := listDBKeys(r.Context(), db, 100)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		writeJSON(w, map[string]any{
			"ok":   true,
			"rows": dbKeys,
		})
	})
	http.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	log.Printf("redis-demo on :%s prefix=%s postgres=on", port, prefix)
	log.Fatal(http.ListenAndServe(":"+port, nil))
}

func ensureTable(ctx context.Context, db *sql.DB) error {
	_, err := db.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS random_keys (
			id BIGSERIAL PRIMARY KEY,
			key TEXT NOT NULL,
			value TEXT NOT NULL,
			created_at TIMESTAMPTZ NOT NULL DEFAULT now()
		)`)
	return err
}

func saveKeys(ctx context.Context, db *sql.DB, keys []map[string]string) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	stmt, err := tx.PrepareContext(ctx, `INSERT INTO random_keys (key, value) VALUES ($1, $2)`)
	if err != nil {
		return err
	}
	defer stmt.Close()
	for _, item := range keys {
		if _, err := stmt.ExecContext(ctx, item["key"], item["value"]); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func listDBKeys(ctx context.Context, db *sql.DB, limit int) ([]map[string]any, error) {
	rows, err := db.QueryContext(ctx, `
		SELECT id, key, value, created_at
		FROM random_keys
		ORDER BY id DESC
		LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []map[string]any{}
	for rows.Next() {
		var id int64
		var key, value string
		var created time.Time
		if err := rows.Scan(&id, &key, &value, &created); err != nil {
			return nil, err
		}
		out = append(out, map[string]any{
			"id":         id,
			"key":        key,
			"value":      value,
			"created_at": created.UTC().Format(time.RFC3339),
		})
	}
	return out, rows.Err()
}

func writeRandomKeys(redisURL, prefix string, n int) ([]map[string]string, error) {
	conn, err := dialRedis(redisURL)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	out := make([]map[string]string, 0, n)
	for i := 0; i < n; i++ {
		suffix, err := randomHex(6)
		if err != nil {
			return nil, err
		}
		key := prefix + "rnd:" + suffix
		value := fmt.Sprintf("%d-%s", time.Now().Unix(), suffix)
		if err := redisDo(conn, "SET", key, value); err != nil {
			return nil, err
		}
		out = append(out, map[string]string{"key": key, "value": value})
	}
	return out, nil
}

func getKeys(redisURL string, names []string) ([]map[string]string, error) {
	conn, err := dialRedis(redisURL)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	out := make([]map[string]string, 0, len(names))
	for _, key := range names {
		value, err := redisGet(conn, key)
		if err != nil {
			return nil, err
		}
		out = append(out, map[string]string{"key": key, "value": value})
	}
	return out, nil
}

func dialRedis(raw string) (net.Conn, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return nil, err
	}
	host := u.Host
	if u.Port() == "" {
		host = net.JoinHostPort(u.Hostname(), "6379")
	}
	conn, err := net.DialTimeout("tcp", host, 5*time.Second)
	if err != nil {
		return nil, err
	}
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	if u.User != nil {
		password, _ := u.User.Password()
		user := u.User.Username()
		if user != "" && user != "default" {
			if err := redisDo(conn, "AUTH", user, password); err != nil {
				conn.Close()
				return nil, err
			}
		} else if password != "" {
			if err := redisDo(conn, "AUTH", password); err != nil {
				conn.Close()
				return nil, err
			}
		}
	}
	return conn, nil
}

func redisDo(conn net.Conn, args ...string) error {
	if _, err := conn.Write(respArray(args...)); err != nil {
		return err
	}
	return readOK(bufio.NewReader(conn))
}

func redisGet(conn net.Conn, key string) (string, error) {
	if _, err := conn.Write(respArray("GET", key)); err != nil {
		return "", err
	}
	return readBulk(bufio.NewReader(conn))
}

func respArray(args ...string) []byte {
	var b strings.Builder
	b.WriteString("*" + strconv.Itoa(len(args)) + "\r\n")
	for _, arg := range args {
		b.WriteString("$" + strconv.Itoa(len(arg)) + "\r\n" + arg + "\r\n")
	}
	return []byte(b.String())
}

func readOK(r *bufio.Reader) error {
	line, err := r.ReadString('\n')
	if err != nil {
		return err
	}
	line = strings.TrimSuffix(line, "\n")
	line = strings.TrimSuffix(line, "\r")
	switch {
	case strings.HasPrefix(line, "+"):
		return nil
	case strings.HasPrefix(line, "-"):
		return fmt.Errorf("redis: %s", strings.TrimPrefix(line, "-"))
	case strings.HasPrefix(line, ":"):
		return nil
	default:
		return fmt.Errorf("redis: unexpected %q", line)
	}
}

func readBulk(r *bufio.Reader) (string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return "", err
	}
	line = strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r")
	if strings.HasPrefix(line, "-") {
		return "", fmt.Errorf("redis: %s", strings.TrimPrefix(line, "-"))
	}
	if !strings.HasPrefix(line, "$") {
		return "", fmt.Errorf("redis: unexpected %q", line)
	}
	n, err := strconv.Atoi(strings.TrimPrefix(line, "$"))
	if err != nil {
		return "", err
	}
	if n < 0 {
		return "", nil
	}
	buf := make([]byte, n+2)
	if _, err := io.ReadFull(r, buf); err != nil {
		return "", err
	}
	return string(buf[:n]), nil
}

func randomHex(n int) (string, error) {
	raw := make([]byte, n)
	if _, err := rand.Read(raw); err != nil {
		return "", err
	}
	return hex.EncodeToString(raw), nil
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

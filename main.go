package main

import (
	"bufio"
	"crypto/rand"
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
)

func main() {
	port := env("PORT", "8080")
	redisURL := os.Getenv("REDIS_URL")
	if redisURL == "" {
		log.Fatal("REDIS_URL is required")
	}
	prefix := os.Getenv("REDIS_PREFIX")
	if prefix == "" {
		prefix = "demo:"
	}
	if !strings.HasSuffix(prefix, ":") {
		prefix += ":"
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
		})
	})
	http.HandleFunc("/keys", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		names := append([]string{}, seen...)
		mu.Unlock()
		keys, err := getKeys(redisURL, names)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		writeJSON(w, map[string]any{
			"ok":     true,
			"prefix": prefix,
			"keys":   keys,
		})
	})
	http.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	log.Printf("redis-demo on :%s prefix=%s", port, prefix)
	log.Fatal(http.ListenAndServe(":"+port, nil))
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

func redisKeys(conn net.Conn, pattern string) ([]string, error) {
	if _, err := conn.Write(respArray("KEYS", pattern)); err != nil {
		return nil, err
	}
	return readArray(bufio.NewReader(conn))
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

func readArray(r *bufio.Reader) ([]string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	line = strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r")
	if strings.HasPrefix(line, "-") {
		return nil, fmt.Errorf("redis: %s", strings.TrimPrefix(line, "-"))
	}
	if !strings.HasPrefix(line, "*") {
		return nil, fmt.Errorf("redis: unexpected %q", line)
	}
	n, err := strconv.Atoi(strings.TrimPrefix(line, "*"))
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, n)
	for i := 0; i < n; i++ {
		item, err := readBulk(r)
		if err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	return out, nil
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

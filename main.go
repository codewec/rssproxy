package main

import (
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/feeds"
	"github.com/mmcdole/gofeed"
)

type Config struct {
	ListenAddr       string       `json:"listen_addr"`
	BaseURL          string       `json:"base_url"` // e.g. "https://feeds.example.com"
	DefaultIntervalS int          `json:"default_interval_seconds"`
	DefaultUserAgent string       `json:"default_user_agent"`
	TimeoutSeconds   int          `json:"timeout_seconds"`
	MaxBodyBytes     int64        `json:"max_body_bytes"`
	MaxItemsPerFeed  int          `json:"max_items_per_feed"`
	Feeds            []FeedConfig `json:"feeds"`
}

type FeedConfig struct {
	Name      string `json:"name"`
	URL       string `json:"url"`
	IntervalS int    `json:"interval_seconds"`
	UserAgent string `json:"user_agent"`
}

type Item struct {
	ID        string
	Title     string
	Link      string
	Content   string
	Author    string
	Published time.Time
	Source    string // feed name
}

type FeedState struct {
	Name        string
	URL         string
	Title       string
	Description string
	Link        string

	UpdatedAt time.Time
	Items     []Item // newest first
	LastErr   string
}

type Aggregator struct {
	cfg    Config
	client *http.Client
	parser *gofeed.Parser

	mu    sync.RWMutex
	feeds map[string]*FeedState
}

func main() {
	if len(os.Args) < 2 {
		log.Fatalf("Usage: %s config.json", os.Args[0])
	}

	cfg, err := loadConfig(os.Args[1])
	if err != nil {
		log.Fatalf("config error: %v", err)
	}
	if cfg.ListenAddr == "" {
		cfg.ListenAddr = ":8080"
	}
	if cfg.DefaultIntervalS <= 0 {
		cfg.DefaultIntervalS = 600
	}
	if cfg.TimeoutSeconds <= 0 {
		cfg.TimeoutSeconds = 15
	}
	if cfg.MaxBodyBytes <= 0 {
		cfg.MaxBodyBytes = 2 << 20 // 2 MiB
	}
	if cfg.MaxItemsPerFeed <= 0 {
		cfg.MaxItemsPerFeed = 50
	}
	if cfg.DefaultUserAgent == "" {
		cfg.DefaultUserAgent = "miniagg/1.0 (+https://example.com)"
	}
	if cfg.BaseURL == "" {
		// Optional, but useful for generated links in output feeds
		cfg.BaseURL = "http://localhost" + cfg.ListenAddr
	}

	agg := NewAggregator(cfg)

	// Register feeds in memory and start periodic updates
	for _, f := range cfg.Feeds {
		if err := agg.AddFeed(f); err != nil {
			log.Fatalf("add feed %q: %v", f.Name, err)
		}
	}

	// HTTP server
	mux := http.NewServeMux()
	mux.HandleFunc("/", agg.handleIndex)
	mux.HandleFunc("/healthz", agg.handleHealth)
	mux.HandleFunc("/feed/", agg.handleFeedByName) // /feed/{name}.xml
	mux.HandleFunc("/all.xml", agg.handleAll)

	srv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           logging(mux),
		ReadHeaderTimeout: 5 * time.Second,
	}

	log.Printf("Listening on %s", cfg.ListenAddr)
	log.Printf("Feeds: %d (endpoints: /feed/{name}.xml, /all.xml)", len(cfg.Feeds))
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("server error: %v", err)
	}
}

func NewAggregator(cfg Config) *Aggregator {
	return &Aggregator{
		cfg: cfg,
		client: &http.Client{
			Timeout: time.Duration(cfg.TimeoutSeconds) * time.Second,
		},
		parser: gofeed.NewParser(),
		feeds:  make(map[string]*FeedState),
	}
}

func loadConfig(path string) (Config, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return Config{}, err
	}
	var cfg Config
	if err := json.Unmarshal(b, &cfg); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func (a *Aggregator) AddFeed(fc FeedConfig) error {
	name := strings.TrimSpace(fc.Name)
	if name == "" {
		return fmt.Errorf("empty name")
	}
	if strings.ContainsAny(name, " /\\") {
		return fmt.Errorf("invalid name %q (no spaces or slashes)", name)
	}
	if fc.URL == "" {
		return fmt.Errorf("empty url")
	}
	interval := fc.IntervalS
	if interval <= 0 {
		interval = a.cfg.DefaultIntervalS
	}
	ua := fc.UserAgent
	if ua == "" {
		ua = a.cfg.DefaultUserAgent
	}

	a.mu.Lock()
	if _, exists := a.feeds[name]; exists {
		a.mu.Unlock()
		return fmt.Errorf("duplicate feed name %q", name)
	}
	state := &FeedState{Name: name, URL: fc.URL}
	a.feeds[name] = state
	a.mu.Unlock()

	// Start background updater worker
	go a.runUpdater(name, fc.URL, time.Duration(interval)*time.Second, ua)

	return nil
}

func (a *Aggregator) runUpdater(name, url string, interval time.Duration, ua string) {
	// Run first update immediately
	a.updateOnce(name, url, ua)

	t := time.NewTicker(interval)
	defer t.Stop()

	for range t.C {
		a.updateOnce(name, url, ua)
	}
}

func (a *Aggregator) updateOnce(name, url, ua string) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(a.cfg.TimeoutSeconds)*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		a.setErr(name, fmt.Sprintf("request: %v", err))
		return
	}
	req.Header.Set("User-Agent", ua)
	req.Header.Set("Accept", "application/rss+xml, application/atom+xml, application/xml;q=0.9, text/xml;q=0.8, */*;q=0.5")

	resp, err := a.client.Do(req)
	if err != nil {
		a.setErr(name, fmt.Sprintf("fetch: %v", err))
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		a.setErr(name, fmt.Sprintf("http %d: %s", resp.StatusCode, strings.TrimSpace(string(body))))
		return
	}

	// Limit response body size for safety
	limited := io.LimitReader(resp.Body, a.cfg.MaxBodyBytes)
	raw, err := io.ReadAll(limited)
	if err != nil {
		a.setErr(name, fmt.Sprintf("read: %v", err))
		return
	}

	feed, err := a.parser.Parse(bytes.NewReader(raw))
	if err != nil {
		// Some sites return HTML/challenge pages; first bytes help debug parsing issues
		peek := string(raw)
		if len(peek) > 200 {
			peek = peek[:200]
		}
		a.setErr(name, fmt.Sprintf("parse: %v (peek: %q)", err, peek))
		return
	}

	items := make([]Item, 0, len(feed.Items))
	for _, it := range feed.Items {
		pub := time.Now().UTC()
		if it.PublishedParsed != nil {
			pub = it.PublishedParsed.UTC()
		} else if it.UpdatedParsed != nil {
			pub = it.UpdatedParsed.UTC()
		}

		link := ""
		if it.Link != "" {
			link = strings.TrimSpace(it.Link)
		}

		content := ""
		if it.Content != "" {
			content = it.Content
		} else if it.Description != "" {
			content = it.Description
		}

		author := ""
		if it.Author != nil {
			author = it.Author.Name
		}

		id := it.GUID
		if id == "" {
			id = it.Link
		}
		if id == "" {
			id = hashID(it.Title + "|" + pub.Format(time.RFC3339) + "|" + content)
		}

		items = append(items, Item{
			ID:        id,
			Title:     strings.TrimSpace(it.Title),
			Link:      link,
			Content:   content,
			Author:    strings.TrimSpace(author),
			Published: pub,
			Source:    name,
		})
	}

	// Keep newest items first and trim to N
	sort.Slice(items, func(i, j int) bool {
		return items[i].Published.After(items[j].Published)
	})
	if len(items) > a.cfg.MaxItemsPerFeed {
		items = items[:a.cfg.MaxItemsPerFeed]
	}

	a.mu.Lock()
	st := a.feeds[name]
	st.Title = strings.TrimSpace(feed.Title)
	st.Description = strings.TrimSpace(feed.Description)
	st.Link = strings.TrimSpace(feed.Link)
	st.Items = items
	st.UpdatedAt = time.Now().UTC()
	st.LastErr = ""
	a.mu.Unlock()

	log.Printf("updated %s (%d items)", name, len(items))
}

func (a *Aggregator) setErr(name, msg string) {
	a.mu.Lock()
	if st := a.feeds[name]; st != nil {
		st.LastErr = msg
		st.UpdatedAt = time.Now().UTC()
	}
	a.mu.Unlock()
	log.Printf("update error %s: %s", name, msg)
}

func (a *Aggregator) handleIndex(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")

	a.mu.RLock()
	defer a.mu.RUnlock()

	fmt.Fprintf(w, "miniagg\n\n")
	fmt.Fprintf(w, "Endpoints:\n")
	fmt.Fprintf(w, "  /feed/{name}.xml\n")
	fmt.Fprintf(w, "  /all.xml\n")
	fmt.Fprintf(w, "  /healthz\n\n")
	fmt.Fprintf(w, "Feeds:\n")
	names := make([]string, 0, len(a.feeds))
	for k := range a.feeds {
		names = append(names, k)
	}
	sort.Strings(names)
	for _, name := range names {
		st := a.feeds[name]
		err := st.LastErr
		if err == "" {
			err = "ok"
		}
		fmt.Fprintf(w, "- %s => %s (items=%d, updated=%s, status=%s)\n",
			st.Name, st.URL, len(st.Items), st.UpdatedAt.Format(time.RFC3339), err)
	}
}

func (a *Aggregator) handleHealth(w http.ResponseWriter, r *http.Request) {
	// Basic health check: service responds and at least one feed updated successfully
	a.mu.RLock()
	defer a.mu.RUnlock()

	anyOK := false
	for _, st := range a.feeds {
		if st.LastErr == "" && !st.UpdatedAt.IsZero() {
			anyOK = true
			break
		}
	}
	if !anyOK && len(a.feeds) > 0 {
		http.Error(w, "no healthy feeds", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok\n"))
}

func (a *Aggregator) handleFeedByName(w http.ResponseWriter, r *http.Request) {
	// /feed/{name}.xml
	p := strings.TrimPrefix(r.URL.Path, "/feed/")
	if p == "" {
		http.NotFound(w, r)
		return
	}
	name := strings.TrimSuffix(p, ".xml")

	a.mu.RLock()
	st := a.feeds[name]
	a.mu.RUnlock()
	if st == nil {
		http.NotFound(w, r)
		return
	}

	out, err := a.renderRSS(st.Title, st.Description, st.Link, st.Items, name)
	if err != nil {
		http.Error(w, "render error: "+err.Error(), 500)
		return
	}
	w.Header().Set("Content-Type", "application/rss+xml; charset=utf-8")
	_, _ = w.Write(out)
}

func (a *Aggregator) handleAll(w http.ResponseWriter, r *http.Request) {
	a.mu.RLock()
	all := make([]Item, 0, 1024)
	for _, st := range a.feeds {
		all = append(all, st.Items...)
	}
	a.mu.RUnlock()

	sort.Slice(all, func(i, j int) bool {
		return all[i].Published.After(all[j].Published)
	})
	if len(all) > a.cfg.MaxItemsPerFeed {
		all = all[:a.cfg.MaxItemsPerFeed]
	}

	title := "All feeds"
	desc := "Merged feed"
	link := strings.TrimRight(a.cfg.BaseURL, "/") + "/all.xml"

	out, err := a.renderRSS(title, desc, link, all, "all")
	if err != nil {
		http.Error(w, "render error: "+err.Error(), 500)
		return
	}
	w.Header().Set("Content-Type", "application/rss+xml; charset=utf-8")
	_, _ = w.Write(out)
}

func (a *Aggregator) renderRSS(title, description, link string, items []Item, feedName string) ([]byte, error) {
	now := time.Now().UTC()
	if title == "" {
		title = "Feed: " + feedName
	}
	if link == "" {
		link = strings.TrimRight(a.cfg.BaseURL, "/") + "/feed/" + feedName + ".xml"
	}

	f := &feeds.Feed{
		Title:       title,
		Link:        &feeds.Link{Href: link},
		Description: description,
		Created:     now,
	}

	feedItems := make([]*feeds.Item, 0, len(items))
	for _, it := range items {
		itemLink := it.Link
		if itemLink == "" {
			itemLink = link
		}
		fi := &feeds.Item{
			Id:      it.ID,
			Title:   it.Title,
			Link:    &feeds.Link{Href: itemLink},
			Content: it.Content,
			Created: it.Published,
		}
		if it.Author != "" {
			fi.Author = &feeds.Author{Name: it.Author}
		}
		// Prefix item title with source when rendering /all.xml
		if feedName == "all" && it.Source != "" {
			fi.Title = fmt.Sprintf("[%s] %s", it.Source, fi.Title)
		}
		feedItems = append(feedItems, fi)
	}
	f.Items = feedItems

	// Build RSS XML
	rss, err := f.ToRss()
	if err != nil {
		return nil, err
	}
	return []byte(rss), nil
}

func hashID(s string) string {
	h := sha1.Sum([]byte(s))
	return hex.EncodeToString(h[:])
}

func logging(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		next.ServeHTTP(w, r)
		log.Printf("%s %s %s", r.Method, r.URL.Path, time.Since(start).Truncate(time.Millisecond))
	})
}

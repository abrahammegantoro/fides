// Package console serves the web pages for watching the outbox and dealing with
// failed messages. It changes rows in the outbox table and never talks to Kafka.
package console

import (
	"bytes"
	"context"
	"embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/abrahammegantoro/fides/internal/config"
	"github.com/abrahammegantoro/fides/internal/outbox"
	"github.com/abrahammegantoro/fides/internal/protobuf"
)

const (
	queryTimeout   = 10 * time.Second
	refreshSeconds = 5
	maxFormBytes   = 16 * 1024
	hexPreview     = 256 // bytes
	timeInput      = "2006-01-02T15:04"
)

//go:embed templates static
var files embed.FS

type server struct {
	store   store
	cfg     config.Config
	decoder *protobuf.Decoder
	log     *slog.Logger
	pages   map[string]*template.Template
}

// New returns the console's web handler.
func New(pool *pgxpool.Pool, cfg config.Config, decoder *protobuf.Decoder, log *slog.Logger) http.Handler {
	s := &server{
		store:   store{pool: pool, table: cfg.Outbox, blocks: cfg.Relay.OnFailure == config.Block},
		cfg:     cfg,
		decoder: decoder,
		log:     log,
		pages:   map[string]*template.Template{},
	}
	for _, name := range []string{"health", "messages", "message", "activity", "settings", "setup", "error"} {
		s.pages[name] = template.Must(template.New("").Funcs(functions).
			ParseFS(files, "templates/layout.html", "templates/"+name+".html"))
	}

	pages := http.NewServeMux()
	pages.HandleFunc("GET /{$}", s.page(s.health))
	pages.HandleFunc("GET /messages", s.page(s.messages))
	pages.HandleFunc("GET /messages/{id}", s.page(s.message))
	pages.HandleFunc("POST /messages/{id}/retry", s.page(s.retry))
	pages.HandleFunc("POST /messages/{id}/skip", s.page(s.skip))
	pages.HandleFunc("GET /activity", s.page(s.activity))
	pages.HandleFunc("GET /settings", s.page(s.settings))
	pages.HandleFunc("GET /setup", s.page(s.setup))
	pages.HandleFunc("GET /setup/schema.sql", s.page(s.downloadSchema))
	pages.HandleFunc("POST /setup/create", s.page(s.createTable))
	pages.Handle("GET /static/", http.FileServerFS(files))
	pages.HandleFunc("GET /", s.page(func(http.ResponseWriter, *http.Request) error { return errNoPage }))

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.healthz) // no data, so any host may ask
	mux.Handle("/", s.checkHost(http.NewCrossOriginProtection().Handler(pages)))
	return secureHeaders(mux)
}

// checkHost only answers to known host names. Otherwise a website could point
// its own name at this machine and read the console through a visitor's browser.
func (s *server) checkHost(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host := r.Host
		if h, _, err := net.SplitHostPort(host); err == nil {
			host = h
		}
		host = strings.Trim(host, "[]")
		allowed := slices.ContainsFunc(s.cfg.Console.AllowedHosts, func(a string) bool { return strings.EqualFold(a, host) })
		if !allowed {
			http.Error(w, "This host name is not allowed. Add it to console.allowed_hosts in the Fides config file.",
				http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func secureHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("Content-Security-Policy", "default-src 'none'; style-src 'self'; script-src 'self'; img-src 'self'; "+
			"connect-src 'self'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'")
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Referrer-Policy", "same-origin")
		if !strings.HasPrefix(r.URL.Path, "/static/") {
			h.Set("Cache-Control", "no-store")
		}
		next.ServeHTTP(w, r)
	})
}

func (s *server) healthz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	if err := s.store.pool.Ping(ctx); err != nil {
		http.Error(w, "database is unavailable", http.StatusServiceUnavailable)
		return
	}
	fmt.Fprintln(w, "ok")
}

// --- Pages

type layout struct {
	Title   string
	Nav     string
	Refresh int // seconds, or 0 to leave the page alone
	Data    any
}

func (s *server) render(w http.ResponseWriter, code int, name string, l layout) error {
	var page bytes.Buffer
	if err := s.pages[name].ExecuteTemplate(&page, "layout", l); err != nil {
		return err
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(code)
	_, _ = page.WriteTo(w)
	return nil
}

type problem struct{ Level, Title, Text string }

func (s *server) health(w http.ResponseWriter, r *http.Request) error {
	h, err := s.store.health(r.Context())
	if err != nil {
		return err
	}
	groups, err := s.store.failureGroups(r.Context())
	if err != nil {
		return err
	}
	var problems []problem
	if h.OldestReady > s.cfg.Console.UnhealthyAfter {
		problems = append(problems, problem{"warning", "Publishing is delayed",
			"A message has been ready for " + duration(h.OldestReady) + ". Check that the relay is running and can reach Kafka."})
	}
	if h.Failed > 0 {
		text := "Retry or skip each one."
		if h.Blocked > 0 {
			text = fmt.Sprintf("%s waiting behind %s. Retry or skip each failed message to let the rest through.",
				plural(h.Blocked, "message is", "messages are"), pick(h.Failed, "it", "them"))
		}
		problems = append(problems, problem{"critical", plural(h.Failed, "message has failed", "messages have failed"), text})
	}
	return s.render(w, http.StatusOK, "health", layout{Title: "Health", Nav: "health", Refresh: refreshSeconds, Data: map[string]any{
		"Health": h, "Problems": problems, "Groups": groups, "GroupLimit": groupLimit,
		// With "delete", published messages are gone, so a count would always be 0.
		"CountsPublished": s.cfg.Relay.AfterPublish != config.Delete,
	}})
}

func (s *server) messages(w http.ResponseWriter, r *http.Request) error {
	query := r.URL.Query()
	get := func(key string) string { return strings.TrimSpace(query.Get(key)) }
	f := filter{Search: get("q"), Status: get("status"), Topic: get("topic"), EventType: get("event_type"), ErrorKey: get("error")}
	var problems []string
	if f.Status != "" && !validStatus(f.Status) {
		problems = append(problems, "Unknown status.")
	}
	for key, target := range map[string]*time.Time{"from": &f.From, "to": &f.To} {
		if value := get(key); value != "" {
			parsed, err := time.Parse(timeInput, value)
			if err != nil {
				problems = append(problems, "Enter \""+key+"\" as a date and time, such as 2026-01-31T09:30.")
			}
			*target = parsed
		}
	}
	if value := get("before"); value != "" {
		before, err := strconv.ParseInt(value, 10, 64)
		if err != nil || before < 1 {
			problems = append(problems, "That page link is not valid.")
		}
		f.Before = before
	}

	data := map[string]any{"Filter": f, "From": get("from"), "To": get("to"), "Problems": problems,
		"Statuses": []string{"pending", "published", "failed", "skipped"},
		"Filtered": f != filter{Before: f.Before}}
	code := http.StatusOK
	if len(problems) > 0 {
		code = http.StatusBadRequest
	} else {
		page, more, err := s.store.list(r.Context(), f)
		if err != nil {
			return err
		}
		data["Messages"] = page
		if more {
			query.Set("before", strconv.FormatInt(page[len(page)-1].Seq, 10))
			data["Older"] = "/messages?" + query.Encode()
		}
		if f.Before > 0 {
			query.Del("before")
			data["Newest"] = "/messages?" + query.Encode()
		}
	}
	return s.render(w, code, "messages", layout{Title: "Messages", Nav: "messages", Data: data})
}

func (s *server) message(w http.ResponseWriter, r *http.Request) error {
	return s.showMessage(w, r, http.StatusOK, "")
}

func (s *server) showMessage(w http.ResponseWriter, r *http.Request, code int, problem string) error {
	id, err := messageID(r)
	if err != nil {
		return err
	}
	d, err := s.store.detail(r.Context(), id)
	if err != nil {
		return err
	}
	l := layout{Title: d.EventType, Nav: "messages", Data: map[string]any{
		"Message": d, "Payload": s.payload(d), "Problem": problem, "Reason": r.PostFormValue("reason"),
		"Done": r.URL.Query().Get("done"), "Now": time.Now(), "MaxReason": maxReasonLength,
	}}
	if d.Status == "pending" {
		l.Refresh = refreshSeconds
	}
	return s.render(w, code, "message", l)
}

func (s *server) retry(w http.ResponseWriter, r *http.Request) error {
	return s.act(w, r, "retried", func(id string) error {
		return s.store.retry(r.Context(), id, r.PostFormValue("confirm") == "yes")
	})
}

func (s *server) skip(w http.ResponseWriter, r *http.Request) error {
	return s.act(w, r, "skipped", func(id string) error {
		return s.store.skip(r.Context(), id, r.PostFormValue("reason"))
	})
}

func (s *server) act(w http.ResponseWriter, r *http.Request, done string, change func(id string) error) error {
	r.Body = http.MaxBytesReader(w, r.Body, maxFormBytes)
	if err := r.ParseForm(); err != nil {
		return s.showMessage(w, r, http.StatusBadRequest, "The form could not be read. The reason may be too long.")
	}
	id, err := messageID(r)
	if err != nil {
		return err
	}
	switch err := change(id); {
	case err == nil:
		s.log.Info("message "+done, "id", id)
		http.Redirect(w, r, "/messages/"+id+"?done="+done, http.StatusSeeOther)
		return nil
	case errors.Is(err, errNotFailed):
		return s.showMessage(w, r, http.StatusConflict,
			"Nothing was changed: this message is no longer failed. Someone may have already dealt with it.")
	case errors.Is(err, errOutOfOrder):
		return s.showMessage(w, r, http.StatusConflict,
			"Nothing was changed: later messages are already published. Tick the box to retry anyway.")
	case errors.Is(err, errNoReason):
		return s.showMessage(w, r, http.StatusBadRequest, "Enter a reason for skipping this message.")
	case errors.Is(err, errLongReason):
		return s.showMessage(w, r, http.StatusBadRequest, fmt.Sprintf("Shorten the reason to %d characters or fewer.", maxReasonLength))
	default:
		return err
	}
}

func (s *server) activity(w http.ResponseWriter, r *http.Request) error {
	actions, err := s.store.activity(r.Context())
	if err != nil {
		return err
	}
	return s.render(w, http.StatusOK, "activity", layout{Title: "Activity", Nav: "activity",
		Data: map[string]any{"Actions": actions, "Limit": activityLimit, "Table": s.cfg.Outbox.Actions()}})
}

func (s *server) settings(w http.ResponseWriter, _ *http.Request) error {
	return s.render(w, http.StatusOK, "settings", layout{Title: "Settings", Nav: "settings", Data: map[string]any{
		"Config": s.cfg, "MessageTypes": s.decoder.Count()}})
}

// --- Setup

// chosenTable reads the names from the form, or uses the configured ones.
func (s *server) chosenTable(r *http.Request) (outbox.Table, error) {
	table := s.cfg.Outbox
	if r.Form.Has("schema") || r.Form.Has("table") {
		table = outbox.Table{Schema: strings.TrimSpace(r.Form.Get("schema")), Name: strings.TrimSpace(r.Form.Get("table"))}
	}
	return table, table.Validate()
}

func (s *server) setup(w http.ResponseWriter, r *http.Request) error {
	if err := r.ParseForm(); err != nil {
		return errBadForm
	}
	return s.showSetup(w, r, http.StatusOK, "")
}

func (s *server) showSetup(w http.ResponseWriter, r *http.Request, code int, problem string) error {
	table, err := s.chosenTable(r)
	data := map[string]any{"Table": table, "Configured": s.cfg.Outbox, "Problem": problem,
		"CanCreate": s.cfg.Console.AllowCreateTable, "Created": r.Form.Get("done") == "created"}
	l := layout{Title: "Setup", Nav: "setup", Data: data}
	if err != nil {
		data["NameProblems"] = strings.Split(err.Error(), "\n")
		return s.render(w, http.StatusBadRequest, "setup", l)
	}
	data["SQL"] = table.CreateSQL()
	// The SQL is useful even when the database can't be reached yet.
	report, err := table.Check(r.Context(), s.store.pool)
	if err != nil {
		s.log.Warn("check the outbox table", "table", table.String(), "error", err)
		data["CheckProblem"] = explain(err).text
	}
	data["Report"] = report
	return s.render(w, code, "setup", l)
}

func (s *server) downloadSchema(w http.ResponseWriter, r *http.Request) error {
	if err := r.ParseForm(); err != nil {
		return errBadForm
	}
	table, err := s.chosenTable(r)
	if err != nil {
		return s.showSetup(w, r, http.StatusBadRequest, "")
	}
	w.Header().Set("Content-Type", "application/sql; charset=utf-8")
	w.Header().Set("Content-Disposition", `attachment; filename="create_`+table.Name+`.sql"`)
	_, _ = io.WriteString(w, table.CreateSQL())
	return nil
}

func (s *server) createTable(w http.ResponseWriter, r *http.Request) error {
	r.Body = http.MaxBytesReader(w, r.Body, maxFormBytes)
	if err := r.ParseForm(); err != nil {
		return errBadForm
	}
	if !s.cfg.Console.AllowCreateTable {
		return s.showSetup(w, r, http.StatusForbidden,
			"Creating tables here is turned off. Run the SQL yourself, or set console.allow_create_table in development.")
	}
	table, err := s.chosenTable(r)
	if err != nil {
		return s.showSetup(w, r, http.StatusBadRequest, "")
	}
	switch err := table.Create(r.Context(), s.store.pool); {
	case errors.Is(err, outbox.ErrExists):
		return s.showSetup(w, r, http.StatusConflict, "Nothing was changed: a table with that name already exists.")
	case err != nil:
		return err
	}
	s.log.Info("outbox table created", "table", table.String())
	http.Redirect(w, r, "/setup?"+url.Values{"schema": {table.Schema}, "table": {table.Name}, "done": {"created"}}.Encode(),
		http.StatusSeeOther)
	return nil
}

func messageID(r *http.Request) (string, error) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		return "", errNotFound
	}
	return id.String(), nil
}

// --- Errors

var (
	errNoPage  = errors.New("no such page")
	errBadForm = errors.New("the form could not be read")
)

type handler func(http.ResponseWriter, *http.Request) error

// page runs a handler with a time limit and turns its error into a page.
func (s *server) page(h handler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), queryTimeout)
		defer cancel()
		err := h(w, r.WithContext(ctx))
		if err == nil || r.Context().Err() != nil {
			return
		}
		e := explain(err)
		if e.code >= http.StatusInternalServerError {
			s.log.Error("request failed", "method", r.Method, "path", r.URL.Path, "error", err)
		}
		if err := s.render(w, e.code, "error", layout{Title: e.title,
			Data: map[string]any{"Title": e.title, "Text": e.text, "Setup": e.setup}}); err != nil {
			s.log.Error("render error page", "error", err)
		}
	}
}

type explanation struct {
	code        int
	title, text string
	setup       bool // the setup page can help
}

func explain(err error) explanation {
	var pgErr *pgconn.PgError
	var connectErr *pgconn.ConnectError
	switch {
	case errors.Is(err, errNoPage):
		return explanation{http.StatusNotFound, "Page not found", "Check the address, or start from Health.", false}
	case errors.Is(err, errBadForm):
		return explanation{http.StatusBadRequest, "The form could not be read", "Go back and try again.", false}
	case errors.Is(err, errNotFound):
		return explanation{http.StatusNotFound, "Message not found",
			"It may have been deleted after it was published. The activity page keeps a record of retries and skips.", false}
	case errors.As(err, &connectErr):
		return explanation{http.StatusServiceUnavailable, "Can't reach PostgreSQL",
			"Check that the database is running and that database_url is right, then reload this page.", false}
	case errors.Is(err, context.DeadlineExceeded):
		return explanation{http.StatusServiceUnavailable, "That took too long",
			"Narrow the search, for example with a status or an aggregate ID, and try again.", false}
	case errors.As(err, &pgErr) && (pgErr.Code == "42P01" || pgErr.Code == "3F000" || pgErr.Code == "42703"): // no such table, schema or column
		return explanation{http.StatusInternalServerError, "The outbox table isn't ready",
			"It is missing or out of date. The setup page shows what to do.", true}
	case errors.As(err, &pgErr) && pgErr.Code == "42501": // insufficient privilege
		return explanation{http.StatusInternalServerError, "The database user isn't allowed to do that",
			"The setup page shows which permissions are missing.", true}
	}
	return explanation{http.StatusInternalServerError, "Something went wrong", "The console's log has the details.", false}
}

// --- Formatting

var functions = template.FuncMap{
	"ago":      ago,
	"duration": duration,
	"number":   number,
	"plural":   plural,
	"stamp":    func(t time.Time) string { return t.UTC().Format("2006-01-02 15:04:05 UTC") },
	"iso":      func(t time.Time) string { return t.UTC().Format(time.RFC3339) },
	"join":     strings.Join,
	"query":    url.QueryEscape,
	"in":       func(t, now time.Time) time.Duration { return t.Sub(now) },
	"header": func(v any) string {
		if s, ok := v.(string); ok {
			return s
		}
		encoded, _ := json.Marshal(v)
		return string(encoded)
	},
}

func ago(t time.Time) string {
	d := time.Since(t)
	if d < time.Second {
		return "just now"
	}
	return duration(d) + " ago"
}

func duration(d time.Duration) string {
	switch {
	case d < time.Minute:
		return fmt.Sprintf("%d s", int(d.Seconds()))
	case d < time.Hour:
		return fmt.Sprintf("%d min", int(d.Minutes()))
	case d < 24*time.Hour:
		hours, minutes := int(d.Hours()), int(d.Minutes())%60
		if minutes == 0 {
			return fmt.Sprintf("%d h", hours)
		}
		return fmt.Sprintf("%d h %d min", hours, minutes)
	}
	return plural(int(d.Hours()/24), "day", "days")
}

// number adds thousands separators.
func number(n int) string {
	digits := strconv.Itoa(n)
	for i := len(digits) - 3; i > 0; i -= 3 {
		digits = digits[:i] + "," + digits[i:]
	}
	return digits
}

func plural(n int, one, many string) string { return number(n) + " " + pick(n, one, many) }

func pick(n int, one, many string) string {
	if n == 1 {
		return one
	}
	return many
}

type payloadView struct {
	Text      string // JSON or plain text
	Truncated bool   // Text is cut short
	Protobuf  bool
	Hex       string // the first raw bytes, for Protobuf
	Problem   string // why a Protobuf payload couldn't be decoded
	Unknown   bool   // a Protobuf payload has fields the definition doesn't
}

func (s *server) payload(d detail) payloadView {
	if d.ContentType != "application/json" {
		return s.protobufPayload(d)
	}
	truncated := len(d.Payload) < d.PayloadSize
	var pretty bytes.Buffer
	if !truncated && json.Indent(&pretty, d.Payload, "", "  ") == nil {
		return payloadView{Text: pretty.String()}
	}
	return payloadView{Text: strings.ToValidUTF8(string(d.Payload), "�"), Truncated: truncated}
}

func (s *server) protobufPayload(d detail) payloadView {
	view := payloadView{Protobuf: true, Hex: hex.Dump(d.Payload[:min(len(d.Payload), hexPreview)])}
	if d.PayloadSize > len(d.Payload) {
		view.Problem = "It is too large to decode here."
		return view
	}
	var messageType string
	if d.MessageType != nil {
		messageType = *d.MessageType
	}
	text, unknown, err := s.decoder.Decode(messageType, d.Payload)
	switch {
	case errors.Is(err, protobuf.ErrUnknownType) && len(s.cfg.Protobuf.DescriptorFiles) == 0:
		view.Problem = "To decode it, list your compiled .proto definitions under protobuf.descriptor_files in the config file."
	case errors.Is(err, protobuf.ErrUnknownType):
		view.Problem = "The loaded definitions don't include this message type. Update the files in protobuf.descriptor_files."
	case err != nil:
		view.Problem = "It doesn't match the definition of its message type."
	}
	if len(text) > payloadPreview {
		text, view.Truncated = strings.ToValidUTF8(text[:payloadPreview], ""), true
	}
	view.Text, view.Unknown = text, unknown
	return view
}
